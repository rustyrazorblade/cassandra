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
import static org.junit.Assert.assertTrue;

/**
 * Proves the two touched extents are tracked by DIRECTION, not by a fixed midpoint, so both the charge
 * and the zero-on-release cover exactly the written bytes.
 *
 * <p>The window is 16 MiB, so the old code's fixed midpoint sat at 8 MiB.  This test writes a contiguous
 * payload that runs PAST that midpoint (0 to 9 MiB) and writes the sort index down from the very top.
 * With the old midpoint scheme, the payload writes above 8 MiB were misclassified as high-extent writes,
 * which pulled the high watermark down to 8 MiB.  Charge then counted the low extent (8 MiB) plus the
 * high extent (the whole 8 MiB from the midpoint to the top), so a 9 MiB payload charged a full 16 MiB
 * window, and release first-touched and zeroed the untouched middle gap.  Both break the lazy-commit
 * promise: a query that needs 9 MiB commits 9 MiB.
 *
 * <p>With the fix, the payload watermark grows up from 0 to the real payload end and the index watermark
 * shrinks down from the top to the real index start, so the charge is about 9 MiB, well under the window.
 */
public class ArenaScratchPoolExtentZeroTest
{
    private static final long WINDOW = 16L * 1024 * 1024; // 16 MiB; old midpoint was 8 MiB
    private static final long PAYLOAD_END = 9L * 1024 * 1024; // contiguous payload runs past the midpoint
    private static final int SLICE = 64 * 1024; // 64 KiB payload write unit
    private static final int INDEX_ENTRY_BYTES = 12; // 8-byte prefix + 4-byte pointer
    private static final int INDEX_ENTRIES = 8;
    private static final byte NONZERO = (byte) 0xAB;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // One 16 MiB window: window_bytes == max_bytes, so the pool holds a single window and a re-acquire
        // returns the same physical slot.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }

    /** The window offset of the sort-index entry for append position {@code p}. */
    private static long entryOffset(long capacity, int p)
    {
        return capacity - (long) (p + 1) * INDEX_ENTRY_BYTES;
    }

    @Test
    public void chargeAndReleaseCoverOnlyTouchedExtents() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        // First tenant: write a payload that crosses the old midpoint, plus a sort index at the top.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace space = scratch.space();
            long capacity = space.capacity();
            assertEquals("single window sized to the config", WINDOW, capacity);

            // Payload grows up from 0 to 9 MiB in contiguous 64 KiB slices.  Slices starting at or above
            // the 8 MiB midpoint are the ones the old code misclassified.
            for (long off = 0; off < PAYLOAD_END; off += SLICE)
                space.slice(off, SLICE).fill(NONZERO);

            // Sort index grows down from the very top: prefix via setLong, pointer via setInt.
            for (int p = 0; p < INDEX_ENTRIES; p++)
            {
                long entry = entryOffset(capacity, p);
                space.setLong(entry, 0x1122334455667788L);
                space.setInt(entry + Long.BYTES, 0x09ABCDEF);
            }

            // The charge must reflect the real payload (~9 MiB) plus the tiny index, not a full window.
            // The old midpoint code charged ~16 MiB here, so this bound fails against it.
            long committed = pool.getStats().committedBytes;
            assertTrue("something must be charged, saw " + committed, committed > 0);
            assertTrue("charge " + committed + " must be well under the " + WINDOW + "-byte window "
                       + "(old midpoint code charged nearly a full window)",
                       committed < WINDOW * 3 / 4);
        }

        // Second tenant: same physical slot.  Every byte the first tenant wrote must read back zero.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace space = scratch.space();
            long capacity = space.capacity();

            // Payload extent: sample the low extent, the bytes past the old midpoint, and the tail.
            for (long off = 0; off + Long.BYTES <= PAYLOAD_END; off += SLICE)
                assertEquals("payload byte at " + off + " must be zero after release", 0L, space.getLong(off));

            // Index extent: every entry's prefix and pointer must be zero.
            for (int p = 0; p < INDEX_ENTRIES; p++)
            {
                long entry = entryOffset(capacity, p);
                assertEquals("index prefix at position " + p + " must be zero", 0L, space.getLong(entry));
                assertEquals("index pointer at position " + p + " must be zero", 0,
                             space.getInt(entry + Long.BYTES));
            }
        }
    }
}
