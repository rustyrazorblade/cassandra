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

package org.apache.cassandra.db.cursorreads;

import org.apache.cassandra.utils.Clock;

/**
 * A {@link Clock} whose wall-clock reading can be FROZEN to a fixed instant for the span of one test,
 * then released. Installed as the process clock via the {@code cassandra.clock} system property before
 * {@link Clock.Global} class-loads (its singleton is {@code final} and set once at class-load, so a
 * custom clock can only be swapped in through that property, never afterward). This follows the in-tree
 * {@code FuzzTestBase.ClockAccess} pattern: the clock stays installed for the whole fork, but delegates
 * to real time unless a test explicitly freezes it, so it does not leak a frozen reading to other test
 * classes in the same JVM.
 *
 * <p>Why freeze at all: a CQL {@code DELETE} stamps its deletion's {@code localDeletionTime} from the
 * write-time wall clock, and CQL cannot set that field. Two fixtures rebuilt from the same seed a
 * second apart therefore carry different {@code localDeletionTime} on every deletion, and a byte/record
 * compare diverges even though the data is identical. Freezing {@code currentTimeMillis} to a fixed
 * instant across both builds removes that skew. See TESTING.md, Determinism.
 *
 * <p>Only {@link #currentTimeMillis()} (and everything derived from it: {@code nowInSeconds},
 * {@code currentTime}, {@code currentTimeMicros}) is frozen. {@link #nanoTime()} always delegates to
 * real time, so timeout and scheduling logic keeps advancing.
 */
public class FreezableClock implements Clock
{
    /** 0 means "not frozen": delegate to real time. Any other value is the frozen wall-clock millis. */
    private static volatile long frozenMillis = 0;

    private final Clock delegate = new Clock.Default();

    /** Required by {@code FBUtilities.construct}; the process instantiates one via the clock property. */
    public FreezableClock() {}

    /** Freezes the wall clock at {@code millis} until {@link #unfreeze()} is called. */
    public static void freezeAt(long millis)
    {
        frozenMillis = millis;
    }

    /** Releases the freeze; the clock delegates to real time again. */
    public static void unfreeze()
    {
        frozenMillis = 0;
    }

    /** True if this clock is the one the process installed, so a test can fail loud when the install lost the race. */
    public static boolean isInstalled()
    {
        return Clock.Global.clock() instanceof FreezableClock;
    }

    @Override
    public long currentTimeMillis()
    {
        long frozen = frozenMillis;
        return frozen != 0 ? frozen : delegate.currentTimeMillis();
    }

    @Override
    public long nanoTime()
    {
        return delegate.nanoTime();
    }
}
