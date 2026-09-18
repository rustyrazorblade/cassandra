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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Burn test for the ArenaScratchPool admission gate and anti-starvation aging.
 *
 * <p>These tests exercise the pool directly, not the SQL path, so they can drive contention and
 * deadlines precisely.  They prove two behaviours the design requires:
 * <ul>
 *   <li>A caller that cannot be admitted by its deadline is rejected with {@link OverloadedException}.</li>
 *   <li>Once a large waiter ages past the threshold, the pool reserves freed capacity for it and
 *       blocks new small admissions until it runs.</li>
 * </ul>
 */
public class ArenaScratchPoolBackpressureTest
{
    private static final long BLOCK = 256 * 1024; // must match ArenaScratchPool.BLOCK_SIZE

    @BeforeClass
    public static void setUpClass()
    {
        // Load config so DatabaseDescriptor.getReadRpcTimeout and the aging-threshold accessor work.
        DatabaseDescriptor.daemonInitialization();
        // Keep the pool small and cheap when this class runs in isolation.  If another test already
        // initialized the singleton, this is a no-op and the tests size themselves off the real pool.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(16 * BLOCK);
    }

    private static long deadlineIn(long millis)
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    /** Block until the pool has at least the expected number of waiters, or the budget runs out. */
    private static void awaitWaiters(ArenaScratchPool pool, int expected, long budgetMillis) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMillis);
        while (pool.getStats().waiterCount < expected)
        {
            if (System.nanoTime() > deadline)
                fail("Timed out waiting for " + expected + " waiter(s); saw " + pool.getStats().waiterCount);
            Thread.sleep(2);
        }
    }

    /**
     * A caller that cannot get its run before the deadline is rejected with OverloadedException, and
     * the rejection is counted.  Releasing the holder restores the pool to full.
     */
    @Test
    public void overloadFiresAtDeadline() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long total = pool.getStats().totalBytes;
        int blocks = (int) (total / BLOCK);
        assertTrue("pool must hold at least 2 blocks for this test", blocks >= 2);

        // Occupy everything but one block, so a two-block request cannot fit.
        long holderBytes = (long) (blocks - 1) * BLOCK;
        long rejectionsBefore = pool.getStats().overloadRejections;

        try (ArenaScratchPool.Lease holder = pool.lease(holderBytes, deadlineIn(60_000)))
        {
            assertEquals(BLOCK, pool.getStats().freeBytes);

            long start = System.nanoTime();
            try
            {
                pool.lease(2 * BLOCK, deadlineIn(200));
                fail("Expected OverloadedException when no run can free before the deadline");
            }
            catch (OverloadedException expected)
            {
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                // It must actually wait for the deadline, not fail instantly.
                assertTrue("rejected too early: " + elapsedMillis + "ms", elapsedMillis >= 150);
            }

            assertEquals(rejectionsBefore + 1, pool.getStats().overloadRejections);
            assertEquals("waiter set must drain after rejection", 0, pool.getStats().waiterCount);
        }

        assertEquals("pool must be fully free after the holder releases", total, pool.getStats().freeBytes);
    }

    /**
     * A small query bypasses a large waiter before the aging threshold, but once the large waiter
     * ages the pool reserves for it: new small queries are refused, and the large query runs as soon
     * as capacity frees.
     */
    @Test
    public void agingReservesForLargeQuery() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long total = pool.getStats().totalBytes;
        int blocks = (int) (total / BLOCK);
        assertTrue("pool must hold at least 3 blocks for this test", blocks >= 3);

        // A generous threshold keeps the "before aging" phase robust against scheduling jitter.
        DatabaseDescriptor.setAggregationScratchAgingThreshold(1000);

        // Occupy all but one block; the large query wants the whole pool and cannot fit yet.
        long holderBytes = (long) (blocks - 1) * BLOCK;
        ArenaScratchPool.Lease holder = pool.lease(holderBytes, deadlineIn(60_000));
        assertEquals(BLOCK, pool.getStats().freeBytes);

        AtomicReference<ArenaScratchPool.Lease> largeLease = new AtomicReference<>();
        AtomicReference<Throwable> largeError = new AtomicReference<>();
        Thread large = new Thread(() -> {
            try
            {
                largeLease.set(pool.lease(total, deadlineIn(30_000)));
            }
            catch (Throwable t)
            {
                largeError.set(t);
            }
        }, "large-waiter");
        large.start();

        try
        {
            // The large query fails admission once and registers as a waiter.
            awaitWaiters(pool, 1, 2_000);

            // Phase 1: before the threshold, a small query bypasses the large waiter.
            try (ArenaScratchPool.Lease small = pool.lease(BLOCK, deadlineIn(2_000)))
            {
                assertNotNull("small query must bypass the large waiter before aging", small);
            }

            // Let the large waiter age past the 1000ms threshold.
            Thread.sleep(1_200);

            // Phase 2: past the threshold, the reservation refuses a new small query even though a
            // block is free.
            try
            {
                pool.lease(BLOCK, deadlineIn(300));
                fail("Expected OverloadedException: reservation must refuse a small query after aging");
            }
            catch (OverloadedException expected)
            {
                // Correct: the aged large waiter has reserved freed capacity.
            }

            // The large query has not been admitted yet; it is still the sole waiter.
            assertNull(largeError.get());
            assertNull(largeLease.get());

            // Release the holder; the reserved large query must now acquire the whole pool.
            holder.close();
            large.join(TimeUnit.SECONDS.toMillis(10));

            assertNull("large query must not error", largeError.get());
            assertNotNull("large query must acquire once capacity frees", largeLease.get());
            assertEquals(total, largeLease.get().capacity());
        }
        finally
        {
            large.join(TimeUnit.SECONDS.toMillis(10));
            if (largeLease.get() != null)
                largeLease.get().close();
            // holder is closed on the success path; close again is a no-op guard for failure paths.
            holder.close();
            DatabaseDescriptor.setAggregationScratchAgingThreshold(500);
        }

        assertEquals("pool must be fully free at the end", total, pool.getStats().freeBytes);
        assertEquals(0, pool.getStats().waiterCount);
    }

    /**
     * Security invariant: a lease never reads a prior tenant's bytes.  Release zeroes each block off
     * the pool lock, but only before its free bit is published, so reuse always sees zeros.  Fill the
     * whole pool with a non-zero pattern, release it, re-lease the same blocks, and assert every byte
     * reads back zero.
     */
    @Test
    public void releaseZeroesBlocksBeforeReuse() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long total = pool.getStats().totalBytes;

        // Lease the whole pool and write a non-zero pattern across every block.
        try (ArenaScratchPool.Lease first = pool.lease(total, deadlineIn(60_000)))
        {
            long blockSize = first.blockSize();
            for (long off = 0; off < total; off += blockSize)
                first.slice(off, blockSize).fill((byte) 0xAB);
        } // close() must zero every block before returning it to the pool

        // Re-lease the whole pool; it reuses the same blocks.  Every block must read back all zeros.
        try (ArenaScratchPool.Lease second = pool.lease(total, deadlineIn(60_000)))
        {
            long blockSize = second.blockSize();
            MemorySegment zeros = MemorySegment.ofArray(new byte[(int) blockSize]);
            for (long off = 0; off < total; off += blockSize)
                assertEquals("residual bytes in reused block at offset " + off,
                             -1, second.slice(off, blockSize).mismatch(zeros));
        }

        assertEquals("pool must be fully free at the end", total, pool.getStats().freeBytes);
    }
}
