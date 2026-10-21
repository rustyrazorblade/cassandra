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
 * class rewrites {@link Runtime#exit(int)} once, through a Java agent, to throw an {@link Error} while at least
 * one caller has called {@link #start()} and not yet {@link #stop()}.  Use {@link #exitStatus(Throwable)} to
 * read the status from that error.
 * <p>
 * The class is shared by all jvm-dtest instances, so the count of callers is one count for the whole JVM.
 */
@Shared
public final class SystemExitTrap
{
    // Must be compile-time constants: the advice below is copied into Runtime, which cannot see this class.
    private static final String PROPERTY = "cassandra.test.system_exit_trap";
    private static final String MESSAGE_PREFIX = "System.exit blocked by SystemExitTrap, status ";

    private static boolean installed;
    private static int callers;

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

    /** Makes System.exit throw until the matching {@link #stop()}.  Calls nest. */
    public static synchronized void start()
    {
        install();
        if (callers++ == 0)
            System.setProperty(PROPERTY, "true"); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    public static synchronized void stop()
    {
        if (callers <= 0)
            throw new IllegalStateException("stop() called without start()");
        if (--callers == 0)
            System.clearProperty(PROPERTY); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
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
            if (Boolean.getBoolean(PROPERTY)) // checkstyle: suppress nearby 'blockSystemPropertyUsage'
                throw new Error(MESSAGE_PREFIX + status);
        }
    }
}
