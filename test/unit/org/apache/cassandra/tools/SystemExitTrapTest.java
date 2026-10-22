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

import java.io.File;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

public class SystemExitTrapTest
{
    @Test
    public void exitThrowsWithItsStatus()
    {
        SystemExitTrap.start();
        try
        {
            Throwable thrown = catchThrowable(() -> System.exit(42));
            assertThat(SystemExitTrap.exitStatus(thrown)).isEqualTo(OptionalInt.of(42));
        }
        finally
        {
            SystemExitTrap.stop();
        }
    }

    @Test
    public void nestedCallsKeepTheTrapUntilTheLastStop()
    {
        SystemExitTrap.start();
        SystemExitTrap.start();
        SystemExitTrap.stop();
        try
        {
            Throwable thrown = catchThrowable(() -> System.exit(3));
            assertThat(SystemExitTrap.exitStatus(thrown)).isEqualTo(OptionalInt.of(3));
        }
        finally
        {
            SystemExitTrap.stop();
        }
    }

    @Test
    public void stopWithoutStartFails()
    {
        assertThatThrownBy(SystemExitTrap::stop).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void exitOnATrappedThreadThrowsWithItsStatus()
    {
        SystemExitTrap.startOnThisThread();
        try
        {
            Throwable thrown = catchThrowable(() -> System.exit(5));
            assertThat(SystemExitTrap.exitStatus(thrown)).isEqualTo(OptionalInt.of(5));
        }
        finally
        {
            SystemExitTrap.stopOnThisThread();
        }
    }

    @Test
    public void stopOnThisThreadNeedsAStartOnTheSameThread() throws InterruptedException
    {
        assertThatThrownBy(SystemExitTrap::stopOnThisThread).isInstanceOf(IllegalStateException.class);

        SystemExitTrap.startOnThisThread();
        try
        {
            AtomicReference<Throwable> fromOtherThread = new AtomicReference<>();
            Thread other = new Thread(() -> fromOtherThread.set(catchThrowable(SystemExitTrap::stopOnThisThread)));
            other.start();
            other.join();
            assertThat(fromOtherThread.get()).isInstanceOf(IllegalStateException.class);
        }
        finally
        {
            SystemExitTrap.stopOnThisThread();
        }
    }

    /**
     * A thread that turned the trap on for itself and never turns it off must not stop another thread from
     * ending the JVM.  The exit ends the JVM, so the check runs in a child JVM.
     */
    @Test
    public void exitOnAnUntrappedThreadEndsTheJvm() throws Exception
    {
        String java = CassandraRelevantProperties.JAVA_HOME.getString() + File.separator + "bin" + File.separator + "java";
        Process child = new ProcessBuilder(java,
                                           "-Djdk.attach.allowAttachSelf=true",
                                           "-Dnet.bytebuddy.experimental=true",
                                           "-XX:+EnableDynamicAgentLoading",
                                           "-cp", CassandraRelevantProperties.JAVA_CLASS_PATH.getString(),
                                           ExitWhileAnotherThreadIsTrapped.class.getName())
                        .inheritIO()
                        .start();
        try
        {
            assertThat(child.waitFor(2, TimeUnit.MINUTES)).as("child JVM ended").isTrue();
            assertThat(child.exitValue()).isEqualTo(ExitWhileAnotherThreadIsTrapped.STATUS);
        }
        finally
        {
            child.destroyForcibly();
        }
    }

    public static final class ExitWhileAnotherThreadIsTrapped
    {
        static final int STATUS = 7;

        public static void main(String[] args) throws InterruptedException
        {
            CountDownLatch trapped = new CountDownLatch(1);
            // not a daemon thread, so the JVM would not end on its own while it waits
            Thread stuck = new Thread(() -> {
                SystemExitTrap.startOnThisThread();
                trapped.countDown();
                try
                {
                    new CountDownLatch(1).await();
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            });
            stuck.start();
            trapped.await();
            System.exit(STATUS);
        }
    }

    @Test
    public void otherErrorsHaveNoExitStatus()
    {
        assertThat(SystemExitTrap.exitStatus(new Error("boom"))).isEmpty();
        assertThat(SystemExitTrap.exitStatus(new AssertionError("System.exit blocked by SystemExitTrap, status 1"))).isEmpty();
        assertThat(SystemExitTrap.exitStatus(null)).isEmpty();
    }
}
