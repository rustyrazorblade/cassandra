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
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

/**
 * FIFO-reservation fairness test for the ArenaScratchPool waiter machinery.
 *
 * <p>When several queries wait, an aged waiter is served before a newer one.  Once the oldest waiter
 * ages past the threshold, the pool reserves the next freed window for it and refuses a newer waiter
 * until the older one runs.  Every acquire is the same size, so aging gives FIFO fairness among the
 * waiters, not a size-based reservation.  The size-based anti-starvation half was retired with the
 * uniform-window model; the machinery stays for waiters blocked on the committed ceiling.
 *
 * <p>This test is deliberately SLOT-bound, not committed-bound.  Config: {@code window_bytes} = 1 MiB,
 * a large ceiling ({@code max_bytes} = 64 MiB), and only two windows
 * ({@code max_concurrent_windows} = 2).  The large ceiling means committed bytes never gate; the two
 * windows do.  A discrete freed window makes the FIFO reservation deterministic, with no race between an
 * aged waiter's admit and its first commit (a taken window commits nothing, so under committed gating a
 * newer waiter could otherwise grab the freed headroom first).
 */
public class ArenaScratchPoolAgingTest
{
    private static final long MIB = 1024 * 1024;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // Two 1 MiB windows under a 64 MiB ceiling.  The ceiling never binds; the two window slots do.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(MIB);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(64 * MIB);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(2);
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
     * When two queries wait on the last window slots, the aged waiter is served first.  Once the oldest
     * waiter ages past the threshold, the pool reserves the next freed window for it and refuses the
     * newer waiter until the older one runs.
     */
    @Test
    public void agingReservesForOldestWaiter() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        int windows = pool.getStats().windowCount;

        // A generous threshold keeps the "before aging" phase robust against scheduling jitter.
        DatabaseDescriptor.setAggregationScratchAgingThreshold(1000);

        // Occupy every window slot; both waiters below must queue.  A taken window commits nothing, so
        // the ceiling stays clear and only the exhausted slots block admission.
        List<ArenaScratchPool.QueryScratch> held = new ArrayList<>();
        for (int i = 0; i < windows; i++)
            held.add(pool.acquire(1, deadlineIn(60_000)));
        assertEquals("all window slots taken", 0, pool.getStats().freeWindows);

        AtomicReference<ArenaScratchPool.QueryScratch> oldLease = new AtomicReference<>();
        AtomicReference<Throwable> oldError = new AtomicReference<>();
        Thread old = new Thread(() -> {
            try
            {
                oldLease.set(pool.acquire(1, deadlineIn(30_000)));
            }
            catch (Throwable t)
            {
                oldError.set(t);
            }
        }, "old-waiter");

        AtomicReference<ArenaScratchPool.QueryScratch> youngLease = new AtomicReference<>();
        AtomicReference<Throwable> youngError = new AtomicReference<>();
        Thread young = new Thread(() -> {
            try
            {
                youngLease.set(pool.acquire(1, deadlineIn(30_000)));
            }
            catch (Throwable t)
            {
                youngError.set(t);
            }
        }, "young-waiter");

        try
        {
            // The old waiter registers first, then ages past the 1000ms threshold.
            old.start();
            awaitWaiters(pool, 1, 2_000);
            Thread.sleep(1_200);

            // The young waiter registers after the old one has aged.
            young.start();
            awaitWaiters(pool, 2, 2_000);

            // Free one window.  The aged old waiter must claim it; the young waiter keeps waiting
            // because the reservation blocks a newer admission.
            held.get(0).close();
            old.join(TimeUnit.SECONDS.toMillis(10));

            assertNull("old waiter must not error", oldError.get());
            assertNotNull("aged old waiter must acquire the freed window", oldLease.get());
            assertNull("young waiter must still be blocked by the reservation", youngLease.get());
            assertNull(youngError.get());

            // Free another window; the young waiter now acquires it.
            held.get(1).close();
            young.join(TimeUnit.SECONDS.toMillis(10));

            assertNull("young waiter must not error", youngError.get());
            assertNotNull("young waiter must acquire once another window frees", youngLease.get());
        }
        finally
        {
            old.join(TimeUnit.SECONDS.toMillis(10));
            young.join(TimeUnit.SECONDS.toMillis(10));
            if (oldLease.get() != null)
                oldLease.get().close();
            if (youngLease.get() != null)
                youngLease.get().close();
            for (int i = 0; i < windows; i++)
                held.get(i).close(); // idempotent; windows 0 and 1 already closed on the success path
            DatabaseDescriptor.setAggregationScratchAgingThreshold(500);
        }

        assertEquals("committed bytes must return to zero", 0, pool.getStats().committedBytes);
        assertEquals(0, pool.getStats().waiterCount);
    }
}
