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

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Admission-gate test for the ArenaScratchPool committed-bytes model.
 *
 * <p>Admission gates on COMMITTED bytes against the node committed-scratch ceiling, NOT on a count of
 * windows.  A window is a cheap address-space reservation, committed lazily as the query fills it, so
 * the pool hands out far more concurrent windows than {@code ceiling / window_bytes}.  Concurrency is
 * bounded by RAM, not by slots.  These tests prove:
 * <ul>
 *   <li>Many small queries, each far smaller than {@code window_bytes}, all admit concurrently even
 *       though there are only {@code ceiling / window_bytes} full-size windows.  Concurrency is
 *       reservation-bound ({@code ceiling / block} small queries), not full-window-slot-bound.</li>
 *   <li>Admission blocks, then rejects with {@link OverloadedException}, when a new query's admission
 *       would run with committed bytes already at the ceiling.  Releasing a holder frees RAM and admits
 *       the next.</li>
 *   <li>A released window is zeroed before reuse, so no query ever reads a prior tenant's bytes.</li>
 * </ul>
 *
 * <p>Config: {@code window_bytes} = 4 MiB, ceiling ({@code max_bytes}) = 16 MiB, and a high
 * {@code max_concurrent_windows} = 256.  So only four full-size windows fill the ceiling, but 256
 * windows are reserved.  The wide gap between 256 slots and four ceiling-fulls is what proves
 * concurrency is RAM-bound: far more than four small queries run at once.
 */
public class ArenaScratchPoolBackpressureTest
{
    private static final long MIB = 1024 * 1024;
    private static final long WINDOW = 4 * MIB;       // window_bytes: largest single resident op
    private static final long CEILING = 16 * MIB;     // committed-scratch ceiling (max_bytes)
    private static final long SMALL_FILL = 64 * 1024;  // per small query; 64 KiB rounds to a whole page

    @BeforeClass
    public static void setUpClass()
    {
        // Load config so DatabaseDescriptor.getReadRpcTimeout and the aging-threshold accessor work.
        DatabaseDescriptor.daemonInitialization();
        // A large window, a small ceiling, and MANY reservable windows.  Four 4 MiB windows fill the
        // 16 MiB ceiling, but 256 windows are reserved, so the concurrency test can hold ~200 small
        // queries at once against the same ceiling.  If another test already initialized the singleton,
        // these are a no-op and the tests size themselves off the real pool.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(CEILING);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(256);
    }

    private static long deadlineIn(long millis)
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    /**
     * Concurrency is reservation-bound, not full-window-slot-bound.  Many small queries, each reserving
     * only one placement block, all admit at once even though only four full-size windows fit the ceiling.
     * If admission gated on {@code ceiling / window_bytes} full-size slots, the fifth acquire would block;
     * it must not.  Far more small queries ({@code ceiling / block}) share the committed ceiling than
     * there are full-size windows.
     *
     * <p>Arena Step 4 made the ceiling a REAL bound: a query reserves its per-query cap (rounded up to one
     * block) at admission, before it commits a byte, so the sum of reservations -- the most those queries
     * can ever commit -- never exceeds the ceiling.  A small query therefore shares the ceiling by its
     * RESERVATION (one block), not by its actual fill; {@code ceiling / block} small queries fit, not the
     * old (unsafe) {@code ceiling / actual-fill}, whose caps could have summed to several times the
     * ceiling had every query filled to its cap.
     */
    @Test
    public void manySmallQueriesAdmitConcurrently() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long ceiling = pool.getStats().committedCeiling;
        long windowBytes = pool.getStats().windowBytes;
        int windows = pool.getStats().windowCount;
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        // A small query reserves its per-query cap rounded up to one placement block; probe the block
        // size so the test sizes its concurrency off the reservation, not the actual 64 KiB fill.
        int block;
        try (ArenaScratchPool.QueryScratch probe = pool.acquire(SMALL_FILL, deadlineIn(5_000)))
        {
            block = probe.space().blockSize();
        }

        int fullSizeSlots = (int) (ceiling / windowBytes);
        int concurrent = (int) (ceiling / block); // small queries that fill the ceiling by reservation
        assertTrue("test needs far more small queries than full-size slots",
                   concurrent > fullSizeSlots * 10);
        assertTrue("pool must reserve enough windows for this test", windows >= concurrent);
        assertTrue("the small fills must total below the ceiling",
                   (long) concurrent * SMALL_FILL < ceiling);

        List<ArenaScratchPool.QueryScratch> held = new ArrayList<>();
        try
        {
            for (int i = 0; i < concurrent; i++)
            {
                // A tight deadline: if admission were slot-bound at ceiling/window_bytes, the fifth
                // acquire would block here and time out, failing the test.  Reservation-bound admission
                // returns at once because the reservations still fit the ceiling.
                ArenaScratchPool.QueryScratch scratch = pool.acquire(SMALL_FILL, deadlineIn(5_000));
                held.add(scratch);
                // Touch 64 KiB so the query actually commits something against the ceiling.
                scratch.space().slice(0, SMALL_FILL).fill((byte) 0x5A);
            }

            // Every small query committed only 64 KiB, so committed stays far below the ceiling even
            // though the reservations fill it exactly: proof it is the reservation total, not the
            // full-window slot count (only 4 fit the ceiling), that governs concurrency.
            long expectedCommitted = (long) concurrent * SMALL_FILL; // 64 KiB rounds to a whole page
            assertEquals("committed bytes must equal the sum of the small fills",
                         expectedCommitted, pool.getStats().committedBytes);
            assertTrue("committed bytes must stay below the ceiling",
                       pool.getStats().committedBytes < ceiling);
            assertEquals("reservations must fill the ceiling exactly",
                         ceiling, pool.getStats().reservedBytes);
            assertEquals("no query may be rejected while the ceiling can still reserve",
                         0, pool.getStats().waiterCount);
        }
        finally
        {
            for (ArenaScratchPool.QueryScratch scratch : held)
                scratch.close();
        }

        assertEquals("committed bytes must return to zero", 0, pool.getStats().committedBytes);
        assertEquals("reserved bytes must return to zero", 0, pool.getStats().reservedBytes);
    }

    /**
     * Admission blocks and then rejects when committed bytes reach the ceiling.  Four 1 MiB queries
     * fill the 4 MiB ceiling; the fifth waits for its deadline and is rejected with
     * {@link OverloadedException}.  Releasing one holder frees RAM and admits a new query.
     */
    @Test
    public void admissionBlocksWhenCommittedReachesCeiling() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long ceiling = pool.getStats().committedCeiling;
        long windowBytes = pool.getStats().windowBytes;

        int fullSizeSlots = (int) (ceiling / windowBytes);
        assertTrue("test needs at least two full-size windows", fullSizeSlots >= 2);
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        long rejectionsBefore = pool.getStats().overloadRejections;

        List<ArenaScratchPool.QueryScratch> held = new ArrayList<>();
        try
        {
            // Fill the ceiling: each query commits a whole window.
            for (int i = 0; i < fullSizeSlots; i++)
            {
                ArenaScratchPool.QueryScratch scratch = pool.acquire(windowBytes, deadlineIn(60_000));
                held.add(scratch);
                scratch.space().slice(0, windowBytes).fill((byte) 0xAB);
            }

            assertEquals("committed bytes must reach the ceiling", ceiling, pool.getStats().committedBytes);

            // No headroom: the next acquire must wait for its deadline, then be rejected.
            long start = System.nanoTime();
            try
            {
                pool.acquire(windowBytes, deadlineIn(200));
                fail("Expected OverloadedException when committed bytes are at the ceiling");
            }
            catch (OverloadedException expected)
            {
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue("rejected too early: " + elapsedMillis + "ms", elapsedMillis >= 150);
            }

            assertEquals(rejectionsBefore + 1, pool.getStats().overloadRejections);
            assertEquals("waiter set must drain after rejection", 0, pool.getStats().waiterCount);

            // Release one holder: RAM frees, and a new query admits.
            held.remove(0).close();
            assertEquals("committed bytes must drop by one window",
                         ceiling - windowBytes, pool.getStats().committedBytes);
            ArenaScratchPool.QueryScratch admitted = pool.acquire(windowBytes, deadlineIn(2_000));
            held.add(admitted);
        }
        finally
        {
            for (ArenaScratchPool.QueryScratch scratch : held)
                scratch.close();
        }

        assertEquals("committed bytes must return to zero", 0, pool.getStats().committedBytes);
    }

    /**
     * Security invariant: a window never reads a prior tenant's bytes.  Release zeroes the touched
     * extents off the pool lock, but only before the window's free bit is published, so reuse always
     * sees zeros.  Lease as many full-size windows as the ceiling allows, fill each with a non-zero
     * pattern, release them, re-lease the same windows, and assert every byte reads back zero.
     */
    @Test
    public void releaseZeroesWindowsBeforeReuse() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long ceiling = pool.getStats().committedCeiling;
        long windowBytes = pool.getStats().windowBytes;

        // Only as many full-size windows as the ceiling holds; more would breach it and block.
        int fit = (int) (ceiling / windowBytes);
        assertTrue("test needs at least one full-size window", fit >= 1);
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        // Lease each window and write a non-zero pattern across the whole of it.
        List<ArenaScratchPool.QueryScratch> first = new ArrayList<>();
        for (int i = 0; i < fit; i++)
        {
            ArenaScratchPool.QueryScratch scratch = pool.acquire(windowBytes, deadlineIn(60_000));
            first.add(scratch);
            long capacity = scratch.space().capacity();
            scratch.space().slice(0, capacity).fill((byte) 0xAB);
        }
        for (ArenaScratchPool.QueryScratch scratch : first)
            scratch.close(); // close() must zero the touched extents before returning the window

        // Re-lease every window; each reuses a recycled window and must read back all zeros.
        List<ArenaScratchPool.QueryScratch> second = new ArrayList<>();
        try
        {
            for (int i = 0; i < fit; i++)
            {
                ArenaScratchPool.QueryScratch scratch = pool.acquire(windowBytes, deadlineIn(60_000));
                second.add(scratch);
                long capacity = scratch.space().capacity();
                MemorySegment zeros = MemorySegment.ofArray(new byte[(int) capacity]);
                assertEquals("residual bytes in reused window " + i,
                             -1, scratch.space().slice(0, capacity).mismatch(zeros));
            }
        }
        finally
        {
            for (ArenaScratchPool.QueryScratch scratch : second)
                scratch.close();
        }

        assertEquals("committed bytes must return to zero", 0, pool.getStats().committedBytes);
    }
}
