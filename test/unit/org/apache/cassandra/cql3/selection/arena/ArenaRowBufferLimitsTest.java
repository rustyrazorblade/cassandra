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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The three capacity-guard branches of {@link ArenaRowBuffer#appendRow} that the collision test
 * ({@link ArenaRowBufferPayloadMeetsIndexTest}) does not reach, plus the exact block-bump boundary and
 * the {@link SpillHandler} seam.  Each guard raises a distinct, specifically worded exception; per
 * TESTING.md ("Test unsupported arguments and states throw exceptions") the message is asserted so a
 * regression that swaps which guard fires, or drops one, is caught.
 *
 * <p>The buffer is constructed with EXPLICIT knobs (columnCount, maxRows, perQueryCap) over a real
 * scratch space rather than reaching the singleton's derived caps, so each limit can be tripped in
 * isolation (TESTING.md, "Dealing with global state").  The window is a generous 4 MiB so the physical
 * window-full guard never fires first except where that is the point under test.
 */
public class ArenaRowBufferLimitsTest
{
    private static final long WINDOW = 4L * 1024 * 1024; // 4 MiB, one window; large so only the tested guard fires
    private static final int BLOCK = 256 * 1024;         // ArenaScratchPool.BLOCK_SIZE, the placement granularity
    private static final int PREFIX = 4;                 // per-column length prefix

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

    private static List<byte[]> singleColumnRow(int dataLen)
    {
        byte[] bytes = new byte[dataLen];
        for (int i = 0; i < dataLen; i++)
            bytes[i] = (byte) i;
        return new ArrayList<>(Arrays.asList(bytes));
    }

    // --------------------------------------------------------------------------------------------
    // Row-count limit: exactly maxRows rows fit; the next append raises "Arena row limit exceeded".
    // --------------------------------------------------------------------------------------------

    @Test
    public void rowCountLimitTripsAtMaxRowsPlusOne() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            int maxRows = 4;
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, maxRows,
                                                       scratch.space().capacity());
            // Exactly maxRows small rows must all fit (the boundary that must NOT throw).
            for (int r = 0; r < maxRows; r++)
                buffer.appendRow(singleColumnRow(8), new boolean[1], r);
            assertEquals(maxRows, buffer.getRowCount());

            try
            {
                buffer.appendRow(singleColumnRow(8), new boolean[1], maxRows);
                fail("expected ArenaCapacityException at maxRows + 1");
            }
            catch (ArenaCapacityException e)
            {
                assertTrue("expected the row-limit message, got: " + e.getMessage(),
                           e.getMessage().contains("Arena row limit exceeded"));
            }
            assertEquals("a rejected append must not have been recorded", maxRows, buffer.getRowCount());
        }
    }

    // --------------------------------------------------------------------------------------------
    // Row-too-large: a record must fit one block.  record == block fits; record == block + 1 raises
    // "Arena row too large".  Boundary on recordSize = PREFIX + dataLen.
    // --------------------------------------------------------------------------------------------

    @Test
    public void recordEqualToOneBlockFits() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());
            // recordSize = PREFIX + dataLen == BLOCK exactly: the largest record that still fits a block.
            buffer.appendRow(singleColumnRow(BLOCK - PREFIX), new boolean[1], 0);
            assertEquals(1, buffer.getRowCount());
        }
    }

    @Test
    public void recordOneOverOneBlockThrows() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());
            try
            {
                // recordSize = PREFIX + dataLen == BLOCK + 1: one byte too wide to place straddle-free.
                buffer.appendRow(singleColumnRow(BLOCK - PREFIX + 1), new boolean[1], 0);
                fail("expected ArenaCapacityException for a record wider than one block");
            }
            catch (ArenaCapacityException e)
            {
                assertTrue("expected the row-too-large message, got: " + e.getMessage(),
                           e.getMessage().contains("Arena row too large"));
            }
        }
    }

    // --------------------------------------------------------------------------------------------
    // Per-query cap: with a cap far below the physical window, the LOGICAL per-query guard fires first
    // and carries the "Query arena limit exceeded" message -- the branch complementary to
    // ArenaRowBufferPayloadMeetsIndexTest, which sets the cap to the whole window so the PHYSICAL guard
    // fires instead.
    // --------------------------------------------------------------------------------------------

    @Test
    public void perQueryCapTripsBeforePhysicalWindow() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            long cap = 2L * BLOCK; // 512 KiB cap inside a 4 MiB window
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 1_000_000, cap);

            // Each record is PREFIX + 1020 = 1024 bytes; ~512 fit under the 512 KiB cap before it trips.
            try
            {
                for (int r = 0; r < 1_000_000; r++)
                    buffer.appendRow(singleColumnRow(1020), new boolean[1], r);
                fail("expected ArenaCapacityException from the per-query cap");
            }
            catch (ArenaCapacityException e)
            {
                assertTrue("expected the per-query-cap message, got: " + e.getMessage(),
                           e.getMessage().contains("Query arena limit exceeded"));
                assertTrue("the cap must trip well before the physical window fills, saw "
                           + buffer.getRowCount() + " rows", buffer.getRowCount() > 100);
            }
        }
    }

    // --------------------------------------------------------------------------------------------
    // Block-bump boundary: a second record that exactly fills the first block's tail is placed in
    // block 0 (no bump); one byte more bumps the whole record to the next block boundary.
    // --------------------------------------------------------------------------------------------

    @Test
    public void secondRecordFillingBlockTailExactlyDoesNotBump() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());
            int r1 = 100_000;              // first record size
            buffer.appendRow(singleColumnRow(r1 - PREFIX), new boolean[1], 0);
            assertEquals("first record starts at 0", 0L, buffer.rowLogicalOffset(0));

            int r2 = BLOCK - r1;           // r1 + r2 == BLOCK exactly: fits the tail, no bump
            buffer.appendRow(singleColumnRow(r2 - PREFIX), new boolean[1], 1);
            assertEquals("a record that exactly fills the block tail is not bumped",
                         (long) r1, buffer.rowLogicalOffset(1));
        }
    }

    @Test
    public void secondRecordOverflowingBlockTailBumpsToNextBlock() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());
            int r1 = 100_000;
            buffer.appendRow(singleColumnRow(r1 - PREFIX), new boolean[1], 0);

            int r2 = BLOCK - r1 + 1;       // r1 + r2 == BLOCK + 1: one byte over, must bump
            buffer.appendRow(singleColumnRow(r2 - PREFIX), new boolean[1], 1);
            assertEquals("a record one byte too big for the tail bumps to the next block boundary",
                         (long) BLOCK, buffer.rowLogicalOffset(1));
        }
    }

    // --------------------------------------------------------------------------------------------
    // SpillHandler seam: an overflow is routed through the injected handler, not thrown directly, so a
    // custom handler's exception propagates.  Regression: a caller that bypassed the seam and threw
    // ArenaCapacityException directly would break the spill-to-disk step this seam exists for.
    // --------------------------------------------------------------------------------------------

    @Test
    public void overflowIsRoutedThroughInjectedSpillHandler() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            SpillMarker marker = new SpillMarker();
            SpillHandler handler = overflow -> { throw new SpillInvoked(overflow, marker); };
            int maxRows = 2;
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), handler, 1, maxRows,
                                                       scratch.space().capacity());
            buffer.appendRow(singleColumnRow(8), new boolean[1], 0);
            buffer.appendRow(singleColumnRow(8), new boolean[1], 1);

            try
            {
                buffer.appendRow(singleColumnRow(8), new boolean[1], 2);
                fail("expected the injected handler to be invoked on overflow");
            }
            catch (SpillInvoked e)
            {
                assertTrue("the handler must receive the built capacity exception",
                           e.overflow.getMessage().contains("Arena row limit exceeded"));
                assertTrue("the handler must have run", e.marker.invoked);
            }
        }
    }

    private static final class SpillMarker
    {
        boolean invoked;
    }

    /** A RuntimeException so the custom handler's failure propagates through appendRow's throws clause. */
    private static final class SpillInvoked extends RuntimeException
    {
        final ArenaCapacityException overflow;
        final SpillMarker marker;

        SpillInvoked(ArenaCapacityException overflow, SpillMarker marker)
        {
            this.overflow = overflow;
            this.marker = marker;
            marker.invoked = true;
        }
    }
}
