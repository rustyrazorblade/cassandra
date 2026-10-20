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
package org.apache.cassandra.cql3.selection.arena;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Proves lazy first-touch commit: a small query touches a few pages of a large reserved window, so the
 * window's resident (committed) memory stays far below its reserved size.  This is the guarantee that
 * makes uniform max-cap windows cheap: reserving a full window per query costs address space, not RAM,
 * until a query actually fills it.
 *
 * <p>The window is one big segment ({@code window_bytes} = 16 MiB, a single-window budget).  A 100-row
 * query commits only the pages its payload and its off-heap sort index touch, which is a small fraction
 * of the window.  Residency is read with {@code mincore} through
 * {@link ArenaScratchPool.ScratchSpace#committedBytes()}; the test skips if the platform rejects it.
 */
public class ArenaScratchPoolLazyCommitTest
{
    private static final long WINDOW = 16L * 1024 * 1024; // 16 MiB

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // One large window: window_bytes == max_bytes, so the pool holds a single 16 MiB window.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }

    private static byte[] pattern(int length, int seed)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++)
            bytes[i] = (byte) ((seed * 31 + i) & 0xFF);
        return bytes;
    }

    @Test
    public void smallQueryCommitsFarLessThanWindow() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace space = scratch.space();
            long capacity = space.capacity();

            long committedBefore = space.committedBytes();
            assumeTrue("mincore unsupported on this platform", committedBefore >= 0);

            // A small query: 100 single-column rows of 64 bytes each.  Payload is a few KB near offset
            // 0; the off-heap sort index is a few hundred bytes near the top of the window.
            ArenaRowBuffer buffer = new ArenaRowBuffer(space, scratch.spillHandler(), 1, 10_000,
                                                       scratch.perQueryCapBytes());
            for (int r = 0; r < 100; r++)
            {
                List<byte[]> row = new ArrayList<>(Arrays.asList(pattern(64, r)));
                buffer.appendRow(row, new boolean[1], r);
            }

            long committedAfter = space.committedBytes();
            assertTrue("mincore must still succeed after writes", committedAfter >= 0);

            // The query touched some pages, but far fewer than the whole window.
            assertTrue("expected some committed pages, saw " + committedAfter, committedAfter > 0);
            assertTrue("small query committed " + committedAfter + " of a " + capacity + "-byte window",
                       committedAfter < capacity / 4);
        }
    }
}
