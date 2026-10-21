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

import org.junit.Test;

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
    public void otherErrorsHaveNoExitStatus()
    {
        assertThat(SystemExitTrap.exitStatus(new Error("boom"))).isEmpty();
        assertThat(SystemExitTrap.exitStatus(new AssertionError("System.exit blocked by SystemExitTrap, status 1"))).isEmpty();
        assertThat(SystemExitTrap.exitStatus(null)).isEmpty();
    }
}
