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

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Poison-reuse gate for the arena scratch pool.
 *
 * <p>A scratch window is reused across queries.  Correctness rests on one invariant: when a query
 * releases a window, the next tenant of that same physical slot must never read a prior tenant's
 * bytes.  {@link ArenaScratchPool.ScratchSpace#close()} keeps the invariant by zeroing exactly the
 * two touched extents (the payload that grows up from 0 and the sort index that grows down from the
 * top) BEFORE it publishes the free bit.  A fresh anonymous page also first-touches to zero.  So the
 * invariant does not depend on any OS reclaim behaviour; it is a byte-exact software guarantee, and
 * this gate is therefore page-size independent.  It holds the same on a 4 KiB-page host and a 16
 * KiB-page host.</p>
 *
 * <p>The gate is the hard precondition for turning the arena JOIN path on by default.  If any test
 * here fails, a reused window can leak a prior tenant's data into a later query result, so the flag
 * must stay off.</p>
 */
public class ArenaScratchPoolPoisonReuseGateTest
{
    private static final long WINDOW = 16L * 1024 * 1024; // 16 MiB
    private static final int SLICE = 64 * 1024; // 64 KiB payload write unit
    private static final int INDEX_ENTRY_BYTES = 12; // 8-byte prefix + 4-byte pointer
    private static final byte POISON = (byte) 0xAB;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        // window_bytes == max_bytes, so the pool holds a single window.  Every re-acquire returns the
        // same physical slot, which is what forces reuse of a prior tenant's bytes.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
        // Turn on the debug superset check: every release scans the whole window and fails if any byte
        // survived the two-extent zeroing.  This hardens every test here, not just the sweeps.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_DEBUG_VERIFY_ZEROING.setBoolean(true);
        // A positive idle-trim interval so the forced-trim test can drive the madvise decommit path.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_IDLE_TRIM_SECONDS.setLong(1);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(120);
    }

    /** The window offset of the sort-index entry for append position {@code p}. */
    private static long entryOffset(long capacity, int p)
    {
        return capacity - (long) (p + 1) * INDEX_ENTRY_BYTES;
    }

    /**
     * Assert that every byte of the window reads zero.  A fresh or correctly released window is fully
     * zero.  A leak shows up as a non-zero long, so this sweep is the direct poison check.
     */
    private static void assertWindowAllZero(ArenaScratchPool.ScratchSpace space, String when)
    {
        long capacity = space.capacity();
        for (long off = 0; off + Long.BYTES <= capacity; off += Long.BYTES)
        {
            long v = space.getLong(off);
            if (v != 0L)
                throw new AssertionError(String.format("%s: window byte offset %d read 0x%016x, not zero; "
                                                       + "a prior tenant leaked into this slot", when, off, v));
        }
    }

    /**
     * Write a payload of {@code payloadBytes} and a sort index of {@code indexEntries} entries, both
     * filled with the POISON pattern, so a later tenant that fails to clear them reads POISON.
     */
    private static void writePoison(ArenaScratchPool.ScratchSpace space, long payloadBytes, int indexEntries)
    {
        for (long off = 0; off < payloadBytes; off += SLICE)
        {
            int len = (int) Math.min(SLICE, payloadBytes - off);
            space.slice(off, len).fill(POISON);
        }
        long capacity = space.capacity();
        for (int p = 0; p < indexEntries; p++)
        {
            long entry = entryOffset(capacity, p);
            space.setLong(entry, 0xABABABABABABABABL);
            space.setInt(entry + Long.BYTES, 0xABABABAB);
        }
    }

    /**
     * The core gate: churn the single window through many tenants, including a large tenant followed
     * by a much smaller one (shrinking reuse), and prove that every tenant reads an all-zero window
     * before it writes.  The shrinking transition is the important one: the bytes the large tenant
     * wrote past the small tenant's high-water must still read zero, or a fixed-extent zeroing scheme
     * would leak them.
     */
    @Test
    public void shrinkingReuseNeverLeaksPriorTenant() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        // Payload sizes per round, in MiB: grow up to nearly full, then shrink hard, then grow again.
        // Round-to-round shrink steps (14 -> 2, 12 -> 1) are the leak-prone transitions.
        long[] payloadMiB = { 14, 2, 12, 1, 8, 3, 15, 1, 6 };
        int[] indexEntries = { 4096, 8, 2048, 4, 1024, 16, 8192, 2, 512 };

        for (int round = 0; round < payloadMiB.length; round++)
        {
            try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
            {
                ArenaScratchPool.ScratchSpace space = scratch.space();
                assertEquals("single window sized to the config", WINDOW, space.capacity());

                // Before this tenant writes anything, the whole window must read zero.  Round 0 gets a
                // fresh window; every later round gets the slot the previous tenant just released.
                assertWindowAllZero(space, "round " + round + " pre-write");

                writePoison(space, payloadMiB[round] * 1024 * 1024, indexEntries[round]);
            }
        }
    }

    /**
     * Forced idle-trim: poison a window, release it, then drive the madvise-decommit path as if the
     * window had sat idle past the trim interval.  Re-acquire the same slot and assert it reads all
     * zero.  This proves the decommit does not resurrect a prior tenant's bytes.  On Linux the trimmed
     * pages refault as zero (MADV_DONTNEED); the release already zeroed the touched extents, so either
     * way the next tenant reads zero.
     */
    @Test
    public void forcedIdleTrimNeverLeaks() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        // First tenant: poison a large payload and a sort index, then release.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            writePoison(scratch.space(), 10L * 1024 * 1024, 1024);
        }

        // Drive the idle-trim as if the clock were well past the 1-second idle interval.
        pool.runIdleTrimForTest(MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(5));

        // Re-acquire the trimmed slot: it must read all zero.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            assertWindowAllZero(scratch.space(), "after forced idle trim");
        }
    }

    /**
     * Concurrency stress: many threads acquire, poison, and release windows in a tight loop over the
     * shared pool.  Every thread, on every fresh acquire, asserts its window reads all zero before it
     * writes.  A release that publishes the free bit before it finishes zeroing would let another
     * thread observe a non-zero byte here.
     */
    @Test
    public void concurrentReuseNeverLeaks() throws Exception
    {
        // A multi-window pool so threads contend for slots and hand slots off to each other.
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        int threads = 8;
        int roundsPerThread = 200;
        CyclicBarrier start = new CyclicBarrier(threads);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread[] workers = new Thread[threads];

        for (int t = 0; t < threads; t++)
        {
            workers[t] = new Thread(() -> {
                try
                {
                    start.await();
                    for (int round = 0; round < roundsPerThread && failure.get() == null; round++)
                    {
                        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
                        {
                            ArenaScratchPool.ScratchSpace space = scratch.space();
                            assertWindowAllZero(space, "concurrent pre-write");
                            // Poison a modest slice; keep it small so many threads churn fast.
                            writePoison(space, 1024L * 1024, 64);
                        }
                    }
                }
                catch (Throwable th)
                {
                    failure.compareAndSet(null, th);
                }
            }, "poison-gate-" + t);
        }

        for (Thread w : workers)
            w.start();
        for (Thread w : workers)
            w.join(TimeUnit.MINUTES.toMillis(2));

        assertNull("a thread observed a leaked or torn window: " + failure.get(), failure.get());
    }
}
