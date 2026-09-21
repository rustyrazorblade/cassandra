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

import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;

/**
 * Proves the idle-window trim is safe to reuse after it decommits.  A window is filled with non-zero
 * bytes, released, then the idle trim is driven ({@code madvise} decommit).  The same physical slot is
 * re-acquired and every byte the first tenant wrote must read back zero, so a decommitted-then-refaulted
 * window never leaks a prior tenant's bytes.
 *
 * <p>The trim is time-gated (default 60 s), so the suite never exercised it.  Rather than wait out the
 * idle interval in real time, the test drives the REAL {@link ArenaScratchPool#trimIdleWindows} through
 * the {@code runIdleTrimForTest} hook with a clock reading well past the idle threshold, so the gate,
 * the decommit, and the refault-on-reuse all run deterministically.
 */
public class ArenaScratchPoolIdleTrimTest
{
    private static final long WINDOW = 16L * 1024 * 1024; // 16 MiB, one window
    private static final int PAYLOAD_BYTES = 256 * 1024;
    private static final int INDEX_ENTRY_BYTES = 12; // 8-byte prefix + 4-byte pointer
    private static final int INDEX_ENTRIES = 8;
    private static final byte NONZERO = (byte) 0xD7;
    private static final long IDLE_TRIM_SECONDS = 1;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // One 16 MiB window: window_bytes == max_bytes, so a re-acquire returns the same physical slot.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
        // A positive interval enables trimming; the test drives the clock, so the value only needs to be
        // small enough that the driven "now" is comfortably past it.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_IDLE_TRIM_SECONDS.setLong(IDLE_TRIM_SECONDS);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }

    private static long entryOffset(long capacity, int p)
    {
        return capacity - (long) (p + 1) * INDEX_ENTRY_BYTES;
    }

    @Test
    public void trimmedWindowReadsBackZeroOnReuse() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        // First tenant: fill a payload extent and a sort index, then release the window.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace space = scratch.space();
            long capacity = space.capacity();
            assertEquals("single window sized to the config", WINDOW, capacity);

            space.slice(0, PAYLOAD_BYTES).fill(NONZERO);
            for (int p = 0; p < INDEX_ENTRIES; p++)
            {
                long entry = entryOffset(capacity, p);
                space.setLong(entry, 0x1122334455667788L);
                space.setInt(entry + Long.BYTES, 0x09ABCDEF);
            }
        }

        // The window is now free.  Drive the idle trim with a clock well past the idle threshold, so the
        // real time-gated trim decommits the free window's pages (madvise).
        long farFuture = MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(IDLE_TRIM_SECONDS * 10);
        pool.runIdleTrimForTest(farFuture);

        // Re-acquire the same slot: after decommit and refault, every byte the first tenant wrote must be
        // zero, so a reused trimmed window never leaks the prior tenant's bytes.
        try (ArenaScratchPool.QueryScratch next = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace reused = next.space();
            long capacity = reused.capacity();
            for (long off = 0; off + Long.BYTES <= PAYLOAD_BYTES; off += 4096)
                assertEquals("payload byte at " + off + " must be zero after decommit and reuse",
                             0L, reused.getLong(off));
            for (int p = 0; p < INDEX_ENTRIES; p++)
            {
                long entry = entryOffset(capacity, p);
                assertEquals("index prefix at position " + p + " must be zero", 0L, reused.getLong(entry));
                assertEquals("index pointer at position " + p + " must be zero", 0,
                             reused.getInt(entry + Long.BYTES));
            }
        }
    }
}
