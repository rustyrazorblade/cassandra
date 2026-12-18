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

package org.apache.cassandra.utils.memory;

import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.utils.memory.ArenaSegmentPool.Region;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Unit tests for {@link ArenaSegmentPool}: the node-global, whole-up-front, G1-style region pool.
 */
public class ArenaSegmentPoolTest
{
    private static final long BASE = 4096;
    private static final long MAX_SEG = 8 * BASE;
    private static final int DEF_UNITS = 1;
    private static final int ALIGN = 8;

    private static ArenaSegmentPool pool(long capacity)
    {
        return new ArenaSegmentPool(capacity, BASE, MAX_SEG, DEF_UNITS, ALIGN);
    }

    /** JUnit 4.12 has no Assert.assertThrows; this is a local equivalent for unchecked-throwing runnables. */
    private static void assertThrows(Class<? extends Throwable> expected, Runnable runnable)
    {
        try
        {
            runnable.run();
        }
        catch (Throwable actual)
        {
            if (expected.isInstance(actual))
                return;
            throw new AssertionError("expected " + expected.getName() + " but got " + actual, actual);
        }
        fail("expected " + expected.getName() + " but nothing was thrown");
    }

    // ------------------------------------------------------------------ construction and validation

    @Test
    public void rejectsNonPositiveCapacity()
    {
        assertThrows(IllegalArgumentException.class, () -> pool(0));
        assertThrows(IllegalArgumentException.class, () -> pool(-BASE));
    }

    @Test
    public void rejectsNonPowerOfTwoAlignment()
    {
        assertThrows(IllegalArgumentException.class,
                     () -> new ArenaSegmentPool(16 * BASE, BASE, MAX_SEG, DEF_UNITS, 6));
    }

    @Test
    public void rejectsNonPowerOfTwoBaseSize()
    {
        assertThrows(IllegalArgumentException.class,
                     () -> new ArenaSegmentPool(16 * 3000, 3000, 8 * 3000, DEF_UNITS, ALIGN));
    }

    @Test
    public void rejectsMaxSegmentNotMultipleOfBase()
    {
        assertThrows(IllegalArgumentException.class,
                     () -> new ArenaSegmentPool(16 * BASE, BASE, BASE + ALIGN, DEF_UNITS, ALIGN));
    }

    @Test
    public void rejectsCapacityNotMultipleOfBase()
    {
        assertThrows(IllegalArgumentException.class,
                     () -> new ArenaSegmentPool(BASE + ALIGN, BASE, MAX_SEG, DEF_UNITS, ALIGN));
    }

    @Test
    public void rejectsDefaultUnitsAboveMax()
    {
        assertThrows(IllegalArgumentException.class,
                     () -> new ArenaSegmentPool(16 * BASE, BASE, MAX_SEG, (int) (MAX_SEG / BASE) + 1, ALIGN));
    }

    // ------------------------------------------------------------------ whole budget up front

    @Test
    public void wholeBudgetIsCommittedUpFront()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            // The entire capacity is allocated as one block on construction, before any region is carved.
            assertEquals(16 * BASE, p.committedBytes());
            assertEquals(0, p.carvedBytes());
            assertEquals(16, p.capacityUnits());
        }
    }

    @Test
    public void carveAdvancesOnlyWhenNoFreeRegionExists()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r1 = p.acquire(1);
            assertEquals(BASE, p.carvedBytes());
            Region r2 = p.acquire(1);
            assertEquals(2 * BASE, p.carvedBytes());

            // Releasing then re-acquiring reuses a carved region; the carve cursor does not advance.
            p.release(r1);
            Region r3 = p.acquire(1);
            assertSame(r1, r3);
            assertEquals(2 * BASE, p.carvedBytes());
            assertNotNull(r2);
        }
    }

    // ------------------------------------------------------------------ acquire, address, bump

    @Test
    public void regionsCarveContiguouslyFromTheWholeBlock()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r1 = p.acquire(1);
            Region r2 = p.acquire(1);
            // Sequential carves are adjacent slices of the one whole block.
            assertEquals(BASE, r2.addressAt(0) - r1.addressAt(0));
        }
    }

    @Test
    public void bumpReturnsAlignedAddressesWithinTheRegion()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r = p.acquire(1);
            long base = r.addressAt(0);

            long a = r.bump(100, ALIGN);
            long b = r.bump(1, ALIGN);
            assertEquals(base, a);              // first payload at the region base
            assertEquals(base + 104, b);        // 100 rounded up to the 8-byte boundary
            assertEquals(0, (a - base) % ALIGN);
            assertEquals(0, (b - base) % ALIGN);
        }
    }

    @Test
    public void bumpReturnsMinusOneWhenTheRegionIsFull()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r = p.acquire(1);
            assertTrue(r.bump((int) BASE, ALIGN) != -1); // fills the whole one-unit region
            assertEquals(-1, r.bump(1, ALIGN));          // no room left
        }
    }

    @Test
    public void addressMapsToWritableMemory()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r = p.acquire(1);
            long off = 64;
            r.memory().set(ValueLayout.JAVA_LONG, off, 0xCAFEBABEL);
            // The raw address is the region base plus the offset, and points at the same bytes.
            assertEquals(r.addressAt(off), r.memory().address() + off);
            assertEquals(0xCAFEBABEL, r.memory().get(ValueLayout.JAVA_LONG, off));
        }
    }

    // ------------------------------------------------------------------ oversize (humongous) regions

    @Test
    public void oversizeRequestCarvesAMultiUnitRegion()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r = p.acquire((int) (2 * BASE)); // needs two base units
            assertEquals(2, r.units());
            assertEquals(2 * BASE, p.carvedBytes());
            assertTrue(r.bump((int) (2 * BASE), ALIGN) != -1); // the whole value fits contiguously
        }
    }

    @Test
    public void oversizeRegionsReuseByExactClass()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region two = p.acquire((int) (2 * BASE));
            p.release(two);
            Region again = p.acquire((int) (2 * BASE));
            assertSame(two, again); // exact-class reuse
        }
    }

    @Test
    public void rejectsSizeAboveMaxSegment()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            assertThrows(IllegalArgumentException.class, () -> p.acquire((int) MAX_SEG + 1));
        }
    }

    @Test
    public void rejectsNonPositiveSize()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            assertThrows(IllegalArgumentException.class, () -> p.acquire(0));
            assertThrows(IllegalArgumentException.class, () -> p.acquire(-1));
        }
    }

    // ------------------------------------------------------------------ budget exhaustion

    @Test
    public void acquireReturnsNullWhenBudgetIsSpent()
    {
        try (ArenaSegmentPool p = pool(2 * BASE))
        {
            assertNotNull(p.acquire(1));
            assertNotNull(p.acquire(1));
            assertNull(p.acquire(1)); // carve cursor at capacity
        }
    }

    @Test
    public void releaseReturnsBudgetForReuseAfterExhaustion()
    {
        try (ArenaSegmentPool p = pool(2 * BASE))
        {
            Region r1 = p.acquire(1);
            Region r2 = p.acquire(1);
            assertNull(p.acquire(1));

            p.release(r1);
            Region r3 = p.acquire(1);
            assertSame(r1, r3);
            assertNotNull(r2);
        }
    }

    // ------------------------------------------------------------------ accounting

    @Test
    public void assignedUnitsTracksAcquireAndRelease()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r1 = p.acquire(1);
            Region r2 = p.acquire((int) (3 * BASE)); // 3 units
            assertEquals(4, p.assignedUnits());
            assertEquals(4, p.peakAssignedUnits());

            p.release(r1);
            assertEquals(3, p.assignedUnits());
            assertEquals(4, p.peakAssignedUnits()); // peak is not reset by release

            p.release(r2);
            assertEquals(0, p.assignedUnits());
        }
    }

    @Test
    public void tailWasteReflectsTheUnusedRemainder()
    {
        try (ArenaSegmentPool p = pool(16 * BASE))
        {
            Region r = p.acquire(1);
            r.bump(100, ALIGN);
            // The cursor sits at the payload end (100); the next allocation would align up to 104, but the tail
            // measured now is limit minus the current cursor.
            assertEquals(BASE - 100, r.tailWaste());
        }
    }

    // ------------------------------------------------------------------ lifecycle

    @Test
    public void closeIsIdempotent()
    {
        ArenaSegmentPool p = pool(16 * BASE);
        p.close();
        p.close(); // second close is a no-op, not an error
    }

    @Test
    public void acquireAfterCloseThrows()
    {
        ArenaSegmentPool p = pool(16 * BASE);
        p.close();
        assertThrows(IllegalStateException.class, () -> p.acquire(1));
    }

    // ------------------------------------------------------------------ concurrency

    @Test
    public void concurrentAcquireNeverOverlapsAndNeverOverCommits() throws Exception
    {
        long capacity = 4096 * BASE; // 4096 one-unit regions
        try (ArenaSegmentPool p = pool(capacity))
        {
            int threads = 16;
            int perThread = 200;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            List<List<Region>> perThreadRegions = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger nulls = new AtomicInteger(0);

            List<Runnable> tasks = new ArrayList<>();
            for (int t = 0; t < threads; t++)
            {
                tasks.add(() -> {
                    List<Region> mine = new ArrayList<>();
                    try
                    {
                        start.await();
                        for (int i = 0; i < perThread; i++)
                        {
                            Region r = p.acquire(1);
                            if (r == null)
                                nulls.incrementAndGet();
                            else
                                mine.add(r);
                        }
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                    }
                    perThreadRegions.add(mine);
                });
            }
            for (Runnable task : tasks)
                pool.submit(task);

            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));

            // Budget is far larger than demand, so no acquire should have failed.
            assertEquals(0, nulls.get());

            // Every region base is distinct: no two threads got the same slice.
            Set<Long> bases = new HashSet<>();
            int total = 0;
            for (List<Region> mine : perThreadRegions)
                for (Region r : mine)
                {
                    total++;
                    assertTrue("duplicate region base", bases.add(r.addressAt(0)));
                }
            assertEquals(threads * perThread, total);

            // Carved bytes never exceed capacity.
            assertTrue(p.carvedBytes() <= capacity);
            assertEquals(total, p.assignedUnits());
        }
    }
}
