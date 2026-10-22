/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tools;

import java.util.HashMap;
import java.util.Map;
import java.util.OptionalInt;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.agent.ByteBuddyAgent;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.dynamic.loading.ClassReloadingStrategy;

import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * Stops System.exit from ending the test JVM, so a test can check the exit status of a tool.
 * <p>
 * JDK 24+ removed the Security Manager (JEP 486), so checkExit can no longer block System.exit.  Instead this
 * class rewrites {@link Runtime#exit(int)} once, through a Java agent, to throw an {@link Error} while the trap
 * is on.  Use {@link #exitStatus(Throwable)} to read the status from that error.
 * <p>
 * {@link #start()} turns the trap on for every thread, until the matching {@link #stop()}.
 * {@link #startOnThisThread()} turns it on only for the calling thread, until the matching
 * {@link #stopOnThisThread()}.  Use the second form when the call might never return, for example a nodetool
 * command on a node that is shut down while it runs: an exit on any other thread, such as the test runner's
 * own exit at the end of the fork, still ends the JVM.
 * <p>
 * The class is shared by all jvm-dtest instances, so its counts are for the whole JVM.
 */
@Shared
public final class SystemExitTrap
{
    // Must be compile-time constants: the advice below is copied into Runtime, which cannot see this class.
    // The value of PROPERTY is ALL_THREADS, or the ids of the trapped threads in the form ",<id>,<id>,".
    private static final String PROPERTY = "cassandra.test.system_exit_trap";
    private static final String ALL_THREADS = "all";
    private static final String MESSAGE_PREFIX = "System.exit blocked by SystemExitTrap, status ";

    private static boolean installed;
    private static int allThreadsCallers;
    private static final Map<Long, Integer> threadCallers = new HashMap<>();

    private SystemExitTrap()
    {
    }

    /**
     * Adds the check to {@link Runtime#exit(int)}.  Does nothing after the first call.  Call it before you capture
     * tool output if you want the output free of agent messages.
     */
    public static synchronized void install()
    {
        if (installed)
            return;
        ByteBuddyAgent.install();
        new ByteBuddy().redefine(Runtime.class)
                       .visit(Advice.to(ExitAdvice.class).on(named("exit").and(takesArguments(int.class))))
                       .make()
                       .load(null, ClassReloadingStrategy.fromInstalledAgent());
        installed = true;
    }

    /** Makes System.exit throw on every thread until the matching {@link #stop()}.  Calls nest. */
    public static synchronized void start()
    {
        install();
        allThreadsCallers++;
        updateProperty();
    }

    public static synchronized void stop()
    {
        if (allThreadsCallers <= 0)
            throw new IllegalStateException("stop() called without start()");
        allThreadsCallers--;
        updateProperty();
    }

    /** Makes System.exit throw on the calling thread until the matching {@link #stopOnThisThread()}.  Calls nest. */
    public static synchronized void startOnThisThread()
    {
        install();
        threadCallers.merge(Thread.currentThread().threadId(), 1, Integer::sum);
        updateProperty();
    }

    public static synchronized void stopOnThisThread()
    {
        long id = Thread.currentThread().threadId();
        Integer count = threadCallers.get(id);
        if (count == null)
            throw new IllegalStateException("stopOnThisThread() called without startOnThisThread() on this thread");
        if (count == 1)
            threadCallers.remove(id);
        else
            threadCallers.put(id, count - 1);
        updateProperty();
    }

    private static void updateProperty()
    {
        if (allThreadsCallers > 0)
        {
            System.setProperty(PROPERTY, ALL_THREADS); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        }
        else if (threadCallers.isEmpty())
        {
            System.clearProperty(PROPERTY);
        }
        else
        {
            StringBuilder ids = new StringBuilder(",");
            for (long id : threadCallers.keySet())
                ids.append(id).append(',');
            System.setProperty(PROPERTY, ids.toString()); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        }
    }

    /** @return the exit status if {@code t} was thrown by a blocked System.exit, otherwise empty */
    public static OptionalInt exitStatus(Throwable t)
    {
        if (t == null || t.getClass() != Error.class)
            return OptionalInt.empty();
        String message = t.getMessage();
        if (message == null || !message.startsWith(MESSAGE_PREFIX))
            return OptionalInt.empty();
        return OptionalInt.of(Integer.parseInt(message.substring(MESSAGE_PREFIX.length())));
    }

    /** Copied into the start of {@link Runtime#exit(int)}.  It may use only JDK classes. */
    static final class ExitAdvice
    {
        @Advice.OnMethodEnter
        static void enter(@Advice.Argument(0) int status)
        {
            String trapped = System.getProperty(PROPERTY); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
            if (trapped != null
                && (trapped.equals(ALL_THREADS) || trapped.contains(',' + Long.toString(Thread.currentThread().threadId()) + ',')))
                throw new Error(MESSAGE_PREFIX + status);
        }
    }
}
