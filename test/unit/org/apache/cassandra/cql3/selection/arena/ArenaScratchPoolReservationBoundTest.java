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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.metrics.CepGuardrailMetrics;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Reservation-bound admission test for the ArenaScratchPool committed-scratch ceiling.
 *
 * <p>The ceiling ({@code max_bytes}) must be a REAL bound, not an advisory gate.  A query reserves its
 * whole per-query cap at admission, before it commits a byte, so the sum of admitted reservations -- and
 * therefore the most those queries can ever commit -- never exceeds the ceiling, however many queries
 * race.  A query that cannot reserve WAITS on the existing waiter machinery and is admitted once a holder
 * releases; it is rejected with {@link OverloadedException} only when its deadline passes.
 *
 * <p>These tests prove:
 * <ul>
 *   <li>Under a concurrent burst of full-window queries, the peak simultaneous committed total never
 *       exceeds the ceiling.  This FAILS against the old optimistic gate (which admitted every racer
 *       while committed was still low, then let them all fill and overshoot) and PASSES with the
 *       reservation bound.</li>
 *   <li>A query blocked on the ceiling is admitted once a holder releases, within its deadline.</li>
 *   <li>A query that cannot be admitted before its deadline is rejected with {@link OverloadedException}.</li>
 *   <li>A per-query reservation larger than the whole ceiling fails fast with a clear error rather than
 *       blocking until the deadline (misconfiguration guard).</li>
 * </ul>
 *
 * <p>Config mirrors the back-pressure test: {@code window_bytes} = 4 MiB, ceiling = 16 MiB, and a high
 * {@code max_concurrent_windows} = 256, so window slots never bind and the committed ceiling is the only
 * limit.  The pool is a program-lifetime singleton, so if another test initialized it first these are a
 * no-op; every test sizes itself off the real pool via {@link ArenaScratchPool#getStats}.
 */
public class ArenaScratchPoolReservationBoundTest
{
    private static final long MIB = 1024 * 1024;
    private static final long WINDOW = 4 * MIB;    // window_bytes: largest single resident op
    private static final long CEILING = 16 * MIB;  // committed-scratch ceiling (max_bytes)

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(CEILING);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(256);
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
     * The ceiling is a REAL bound under a concurrent burst.  Launch more full-window queries than the
     * ceiling can hold, each of which fills its whole window as payload, and prove the peak simultaneous
     * committed total never exceeds the ceiling.
     *
     * <p>Against the OLD optimistic gate this FAILS: every racer passed the {@code committed < ceiling}
     * check while committed was still near zero, all were admitted, and once they filled the committed
     * total reached (threads x window_bytes), far over the ceiling.  With reservation, at most
     * {@code ceiling / window_bytes} queries reserve at once, so committed can never overshoot.
     */
    @Test
    public void reservationBoundsPeakCommittedUnderConcurrentBurst() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long ceiling = pool.getStats().committedCeiling;
        long windowBytes = pool.getStats().windowBytes;
        int windowCount = pool.getStats().windowCount;

        int fit = (int) (ceiling / windowBytes);       // full-window queries that fill the ceiling
        assertTrue("test needs at least one full-size window under the ceiling", fit >= 1);
        int threads = fit * 2 + 1;                       // more than the ceiling can hold at once
        assertTrue("pool must reserve enough window slots that the OLD gate would admit every racer " +
                   "(so the overshoot is proven to come from the ceiling gate, not slot exhaustion)",
                   windowCount >= threads);
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        CountDownLatch filled = new CountDownLatch(threads);
        CountDownLatch release = new CountDownLatch(1);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        List<Thread> workers = new ArrayList<>();

        for (int i = 0; i < threads; i++)
        {
            Thread t = new Thread(() -> {
                ArenaScratchPool.QueryScratch scratch = null;
                try
                {
                    // Generous deadline: on the reservation path a racer may WAIT for a holder to
                    // release, well past the main thread's short sampling window below.
                    scratch = pool.acquire(windowBytes, deadlineIn(60_000));
                    scratch.space().slice(0, windowBytes).fill((byte) 0x5A); // commit the whole window
                    filled.countDown();
                    release.await();
                }
                catch (Throwable ex)
                {
                    errors.add(ex);
                    filled.countDown();
                }
                finally
                {
                    if (scratch != null)
                        scratch.close();
                }
            }, "burst-" + i);
            workers.add(t);
        }

        try
        {
            for (Thread t : workers)
                t.start();

            // The OLD gate admits every racer, so all `threads` fill and `filled` reaches zero fast; the
            // committed total then read is (threads x window_bytes), over the ceiling.  The reservation
            // bound admits only `fit` at a time, so `filled` never reaches zero within this window: we
            // wait it out, then read the committed total of the `fit` queries that ARE holding.
            filled.await(3, TimeUnit.SECONDS);
            long peakCommitted = pool.getStats().committedBytes;
            long peakReserved = pool.getStats().reservedBytes;
            release.countDown();

            for (Thread t : workers)
                t.join(TimeUnit.SECONDS.toMillis(60));

            assertTrue("a burst worker failed: " + errors, errors.isEmpty());
            assertTrue("peak committed must never exceed the ceiling: " + peakCommitted + " > " + ceiling,
                       peakCommitted <= ceiling);
            assertTrue("peak reserved must never exceed the ceiling: " + peakReserved + " > " + ceiling,
                       peakReserved <= ceiling);
        }
        finally
        {
            release.countDown();
            for (Thread t : workers)
                t.join(TimeUnit.SECONDS.toMillis(60));
        }

        assertEquals("committed bytes must return to zero", 0, pool.getStats().committedBytes);
        assertEquals("reserved bytes must return to zero", 0, pool.getStats().reservedBytes);
        assertEquals("waiter set must drain", 0, pool.getStats().waiterCount);
    }

    /**
     * A query blocked on the ceiling is admitted once a holder releases, within its deadline.  Fill the
     * ceiling with full-window queries, start one more in a thread (which must block on the reservation),
     * then release a holder and confirm the blocked query acquires.
     */
    @Test
    public void waitingQueryAdmittedWhenHolderReleases() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long ceiling = pool.getStats().committedCeiling;
        long windowBytes = pool.getStats().windowBytes;

        int fit = (int) (ceiling / windowBytes);
        assertTrue("test needs at least one full-size window under the ceiling", fit >= 1);
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        List<ArenaScratchPool.QueryScratch> held = new ArrayList<>();
        for (int i = 0; i < fit; i++)
        {
            ArenaScratchPool.QueryScratch scratch = pool.acquire(windowBytes, deadlineIn(60_000));
            held.add(scratch);
            scratch.space().slice(0, windowBytes).fill((byte) 0xAB);
        }
        assertEquals("reservations must fill the ceiling", ceiling - (ceiling % windowBytes),
                     pool.getStats().reservedBytes);

        AtomicReference<ArenaScratchPool.QueryScratch> waiterLease = new AtomicReference<>();
        AtomicReference<Throwable> waiterError = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try
            {
                waiterLease.set(pool.acquire(windowBytes, deadlineIn(30_000)));
            }
            catch (Throwable t)
            {
                waiterError.set(t);
            }
        }, "reservation-waiter");

        try
        {
            waiter.start();
            awaitWaiters(pool, 1, 5_000);
            assertNull("waiter must not be admitted while the ceiling is full", waiterLease.get());

            // Free one reservation: the blocked query must now admit within its deadline.
            held.remove(0).close();
            waiter.join(TimeUnit.SECONDS.toMillis(10));

            assertNull("waiter must not error", waiterError.get());
            assertNotNull("waiter must acquire once a holder releases", waiterLease.get());
        }
        finally
        {
            waiter.join(TimeUnit.SECONDS.toMillis(10));
            if (waiterLease.get() != null)
                waiterLease.get().close();
            for (ArenaScratchPool.QueryScratch scratch : held)
                scratch.close();
        }

        assertEquals("committed bytes must return to zero", 0, pool.getStats().committedBytes);
        assertEquals("reserved bytes must return to zero", 0, pool.getStats().reservedBytes);
    }

    /**
     * A query that cannot reserve before its deadline is rejected with {@link OverloadedException}
     * (current behavior preserved).  Fill the ceiling, then acquire with a short deadline.
     */
    @Test
    public void admissionRejectedAtDeadline() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long ceiling = pool.getStats().committedCeiling;
        long windowBytes = pool.getStats().windowBytes;

        int fit = (int) (ceiling / windowBytes);
        assertTrue("test needs at least one full-size window under the ceiling", fit >= 1);
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);
        long rejectionsBefore = pool.getStats().overloadRejections;

        List<ArenaScratchPool.QueryScratch> held = new ArrayList<>();
        try
        {
            for (int i = 0; i < fit; i++)
                held.add(pool.acquire(windowBytes, deadlineIn(60_000)));

            long start = System.nanoTime();
            try
            {
                pool.acquire(windowBytes, deadlineIn(200));
                fail("Expected OverloadedException when the ceiling is fully reserved");
            }
            catch (OverloadedException expected)
            {
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue("rejected too early: " + elapsedMillis + "ms", elapsedMillis >= 150);
            }

            assertEquals(rejectionsBefore + 1, pool.getStats().overloadRejections);
            assertEquals("waiter set must drain after rejection", 0, pool.getStats().waiterCount);
        }
        finally
        {
            for (ArenaScratchPool.QueryScratch scratch : held)
                scratch.close();
        }

        assertEquals("reserved bytes must return to zero", 0, pool.getStats().reservedBytes);
    }

    /**
     * A per-query reservation larger than the whole ceiling can never be admitted, so it must fail fast
     * with a clear error naming both values rather than blocking until the deadline.  This exercises the
     * admission guard directly: normal config clamps a query's reservation to {@code window_bytes} (which
     * always fits the ceiling), so the degenerate case only arises for a misconfigured tiny ceiling.
     */
    @Test
    public void perQueryReservationLargerThanCeilingFailsFast()
    {
        long ceiling = 4 * MIB;
        long oversizedReservation = 8 * MIB;
        // The ceiling-rejection meter must move when this guard throws, and the roll-up with it.  The
        // meters are program-lifetime static counters, so measure a delta around the one throw.
        long ceilingBefore = CepGuardrailMetrics.instance.arenaCeilingRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();
        try
        {
            ArenaScratchPool.checkReservationFitsCeiling(oversizedReservation, ceiling);
            fail("Expected ArenaCapacityException when the reservation exceeds the ceiling");
        }
        catch (ArenaCapacityException expected)
        {
            String message = expected.getMessage();
            assertTrue("error must name the reservation: " + message,
                       message.contains(String.valueOf(oversizedReservation)));
            assertTrue("error must name the ceiling: " + message,
                       message.contains(String.valueOf(ceiling)));
        }
        assertEquals("ceiling-rejection meter must move by one",
                     ceilingBefore + 1, CepGuardrailMetrics.instance.arenaCeilingRejected.getCount());
        assertEquals("roll-up meter must move by one",
                     totalBefore + 1, CepGuardrailMetrics.instance.totalRejected.getCount());
    }

    /** A reservation that fits the ceiling passes the guard. */
    @Test
    public void reservationFittingCeilingPassesGuard() throws Exception
    {
        ArenaScratchPool.checkReservationFitsCeiling(4 * MIB, 16 * MIB);
        ArenaScratchPool.checkReservationFitsCeiling(16 * MIB, 16 * MIB); // exactly at the ceiling fits
    }

    /**
     * A query that ASKS for far more than the ceiling must not fail fast: its reservation clamps to
     * {@code window_bytes}, which always fits.  This guards against over-rejecting a large request that
     * only ever uses one window.
     */
    @Test
    public void oversizedRequestClampsToWindowAndAdmits() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        long windowBytes = pool.getStats().windowBytes;
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        // Ask for far more than the whole ceiling; the cap clamps to one window and admits.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(Long.MAX_VALUE / 2, deadlineIn(5_000)))
        {
            assertEquals("per-query cap clamps to the window size", windowBytes, scratch.perQueryCapBytes());
            assertEquals("one clamped query reserves one window", windowBytes, pool.getStats().reservedBytes);
        }

        assertEquals("reserved bytes must return to zero", 0, pool.getStats().reservedBytes);
    }
}
