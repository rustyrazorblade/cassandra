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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Contract tests for {@link ArenaScratchPool.ScratchSpace} and {@link ArenaScratchPool.QueryScratch}:
 * bounds checks, the released-state guard, the per-query cap rounding, the acquire->fill->release->
 * re-acquire state transition, and the cancellation flag.  These cover the "unsupported arguments and
 * states throw exceptions" and "state transitions" rules of TESTING.md that the existing pool tests
 * (which focus on admission, aging, and zero-on-release) do not.
 *
 * <p>One window config: {@code window_bytes} = 1 MiB, {@code max_bytes} = 1 MiB, so the pool holds a
 * single physical window and a re-acquire returns the same slot.  The pool is a JVM-lifetime singleton
 * that reads this once, so this class relies on the per-class test fork; it must not share a JVM with a
 * differently sized arena test.
 */
public class ArenaScratchSpaceContractTest
{
    private static final long WINDOW = 1024L * 1024;   // 1 MiB == 4 blocks of 256 KiB
    private static final long BLOCK = 256L * 1024;      // ArenaScratchPool.BLOCK_SIZE

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }

    // --------------------------------------------------------------------------------------------
    // Bounds: checkBounds throws IllegalArgumentException past capacity, at the exact boundary it does not.
    // Regression: a dropped or off-by-one bounds check would let a slice read/write past the window into
    // a neighbouring window's memory.
    // --------------------------------------------------------------------------------------------

    @Test
    public void sliceAtExactCapacityBoundaryIsAllowed() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            long capacity = scratch.space().capacity();
            // offset + size == capacity is the last legal slice; it must not throw.
            scratch.space().slice(capacity - BLOCK, BLOCK).fill((byte) 1);
            // The 8-byte index read/write at the very top entry is in bounds too.
            scratch.space().setLong(capacity - Long.BYTES, 0x0102030405060708L);
            assertEquals(0x0102030405060708L, scratch.space().getLong(capacity - Long.BYTES));
        }
    }

    @Test
    public void sliceOnePastCapacityThrows() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            long capacity = scratch.space().capacity();
            try
            {
                scratch.space().slice(capacity - BLOCK + 1, BLOCK); // offset + size == capacity + 1
                fail("expected IllegalArgumentException for a slice one byte past capacity");
            }
            catch (IllegalArgumentException e)
            {
                assertTrue("message must name the capacity breach, got: " + e.getMessage(),
                           e.getMessage().contains("exceeds window capacity"));
            }
        }
    }

    @Test
    public void negativeOffsetAndNegativeSizeThrow() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace space = scratch.space();
            assertThrowsIAE(() -> space.slice(-1, 16));
            assertThrowsIAE(() -> space.slice(0, -1));
            assertThrowsIAE(() -> space.getInt(space.capacity() - 3)); // offset + 4 > capacity
            assertThrowsIAE(() -> space.getLong(space.capacity() - 7)); // offset + 8 > capacity
            assertThrowsIAE(() -> space.setInt(space.capacity() - 3, 0));
            assertThrowsIAE(() -> space.setLong(space.capacity() - 7, 0));
        }
    }

    // --------------------------------------------------------------------------------------------
    // Released-state guard: every access after close throws IllegalStateException.
    // Regression: dropping the guard would be a use-after-free reading a freed/zeroed or re-leased window.
    // --------------------------------------------------------------------------------------------

    @Test
    public void accessAfterReleaseThrows() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline());
        ArenaScratchPool.ScratchSpace space = scratch.space();
        space.slice(0, 16).fill((byte) 7);
        scratch.close();

        assertThrowsReleased(() -> space.slice(0, 16));
        assertThrowsReleased(() -> space.getInt(0));
        assertThrowsReleased(() -> space.getLong(0));
        assertThrowsReleased(() -> space.setInt(0, 1));
        assertThrowsReleased(() -> space.setLong(0, 1));
    }

    // --------------------------------------------------------------------------------------------
    // State transition: acquire -> fill -> release -> re-acquire reuses the freed window, and the pool
    // returns to zero committed bytes at each release.  Regression: a leaked charge or an un-freed slot
    // would leave committedBytes non-zero or block the re-acquire.
    // --------------------------------------------------------------------------------------------

    @Test
    public void acquireFillReleaseReacquireCycles() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        assertEquals("pool must start idle", 0, pool.getStats().committedBytes);

        for (int cycle = 0; cycle < 3; cycle++)
        {
            ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline());
            scratch.space().slice(0, BLOCK).fill((byte) 0xC3);
            assertTrue("fill must commit at least the touched block",
                       pool.getStats().committedBytes >= BLOCK);
            scratch.close();
            assertEquals("release must return all committed bytes", 0, pool.getStats().committedBytes);
        }
    }

    @Test
    public void doubleCloseIsIdempotent() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline());
        scratch.space().slice(0, BLOCK).fill((byte) 0x5A);
        scratch.close();
        scratch.close(); // second close must be a harmless no-op
        assertEquals("committed bytes must be zero after a double close", 0, pool.getStats().committedBytes);
    }

    // --------------------------------------------------------------------------------------------
    // Cancellation flag transition: starts false, cancel() flips it, and cancel does not release.
    // Regression: a broken flag would defeat the operator's cooperative cancellation check.
    // --------------------------------------------------------------------------------------------

    @Test
    public void cancelFlagTransitions() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            assertFalse("a fresh query is not cancelled", scratch.isCancelled());
            scratch.cancel();
            assertTrue("cancel() must set the flag", scratch.isCancelled());
            // Cancel is cooperative: it must NOT release the window, so the space still works.
            scratch.space().slice(0, 16).fill((byte) 1);
        }
    }

    // --------------------------------------------------------------------------------------------
    // Per-query cap rounding: the requested cap rounds UP to a whole 256 KiB block and clamps to the
    // physical window.  Boundaries: 1 -> one block; exactly one block -> one block; one-over -> two
    // blocks; a request larger than the window -> clamped to the window.  Regression: broken rounding
    // would let ArenaRowBuffer under- or over-fill the window.
    // --------------------------------------------------------------------------------------------

    @Test
    public void perQueryCapRoundsUpToBlockAndClampsToWindow() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        try (ArenaScratchPool.QueryScratch s = pool.acquire(1, deadline()))
        {
            assertEquals("a 1-byte request rounds up to one block", BLOCK, s.perQueryCapBytes());
        }
        try (ArenaScratchPool.QueryScratch s = pool.acquire(BLOCK, deadline()))
        {
            assertEquals("a whole-block request stays one block", BLOCK, s.perQueryCapBytes());
        }
        try (ArenaScratchPool.QueryScratch s = pool.acquire(BLOCK + 1, deadline()))
        {
            assertEquals("one byte over a block rounds up to two blocks", 2 * BLOCK, s.perQueryCapBytes());
        }
        try (ArenaScratchPool.QueryScratch s = pool.acquire(WINDOW * 4, deadline()))
        {
            assertEquals("a request larger than the window clamps to the window",
                         WINDOW, s.perQueryCapBytes());
        }
    }

    // --------------------------------------------------------------------------------------------
    // Helpers.
    // --------------------------------------------------------------------------------------------

    private interface Access
    {
        void run();
    }

    private static void assertThrowsIAE(Access access)
    {
        try
        {
            access.run();
            fail("expected IllegalArgumentException for an out-of-bounds access");
        }
        catch (IllegalArgumentException expected)
        {
            // expected
        }
    }

    private static void assertThrowsReleased(Access access)
    {
        try
        {
            access.run();
            fail("expected IllegalStateException after release");
        }
        catch (IllegalStateException e)
        {
            assertTrue("message must say the space is released, got: " + e.getMessage(),
                       e.getMessage().contains("already released"));
        }
    }
}
