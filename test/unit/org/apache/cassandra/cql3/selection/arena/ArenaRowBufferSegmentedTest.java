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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Correctness tests for the segmented (layout B) {@link ArenaRowBuffer}.
 *
 * <p>These tests drive the buffer directly over a real query scratch, not through the SQL path, so they can
 * force the exact placement conditions the design must hold:
 * <ul>
 *   <li>Straddle-free placement: a row that does not fit the current block tail bumps whole to the
 *       next block boundary, so no column read ever crosses a block edge.</li>
 *   <li>The per-block slice path: a distinct byte pattern per row round-trips through
 *       {@code extractRow}, proving every column read lands in the right block.</li>
 *   <li>The off-heap sort index: {@code swapIndex} / {@code pointerAt} permute a row order without
 *       touching the payload.</li>
 *   <li>The group-hash cache round-trips per row.</li>
 *   <li>Null columns encode with the NULL_LEN sentinel and read back as null.</li>
 * </ul>
 */
public class ArenaRowBufferSegmentedTest
{
    @BeforeClass
    public static void setUpClass()
    {
        // Load config so the read-timeout deadline accessor works.
        DatabaseDescriptor.daemonInitialization();
        // Keep the pool small when this class runs in isolation.  If another test already initialized
        // the singleton, this is a no-op and the tests size themselves off the real pool.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(16L * 256 * 1024);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }

    private static List<byte[]> row(byte[]... columns)
    {
        return new ArrayList<>(Arrays.asList(columns));
    }

    private static boolean[] noNulls(int columnCount)
    {
        return new boolean[columnCount];
    }

    private static byte[] pattern(int length, int seed)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++)
            bytes[i] = (byte) ((seed * 31 + i) & 0xFF);
        return bytes;
    }

    /**
     * A row that does not fit the current block tail bumps whole to the next block boundary, and no
     * read ever straddles a block edge.  Three ~100 KB single-column rows in 256 KiB blocks: rows 0
     * and 1 fill most of block 0, so row 2 cannot fit its tail and must start exactly at the block
     * boundary.
     */
    @Test
    public void straddleFreeBumpStartsOnBlockBoundary() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        // Two blocks give room for the bumped third row.
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(400_000, deadline()))
        {
            int blockSize = scratch.space().blockSize();
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());

            byte[] a = pattern(100_000, 1);
            byte[] b = pattern(100_000, 2);
            byte[] c = pattern(100_000, 3);
            buffer.appendRow(row(a), noNulls(1), 10);
            buffer.appendRow(row(b), noNulls(1), 20);
            buffer.appendRow(row(c), noNulls(1), 30);

            // Rows 0 and 1 sit in block 0; their combined size exceeds one block, so row 2 bumped.
            assertEquals("row 0 starts at offset 0", 0L, buffer.rowLogicalOffset(0));
            assertTrue("rows 0 and 1 must share block 0", buffer.rowLogicalOffset(1) < blockSize);
            assertEquals("bumped row must start on the next block boundary",
                         (long) blockSize, buffer.rowLogicalOffset(2));

            // Every column still round-trips: the bump did not corrupt any record.
            assertArrayEquals(a, buffer.extractRow(0).get(0));
            assertArrayEquals(b, buffer.extractRow(1).get(0));
            assertArrayEquals(c, buffer.extractRow(2).get(0));
        }
    }

    /**
     * Many multi-column rows with a distinct byte pattern per row round-trip through the per-block
     * slice path.  The rows span more than one block, so a wrong block or offset shows up as a
     * mismatched pattern.
     */
    @Test
    public void perBlockSliceRoundTripsAcrossBlocks() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(1_000_000, deadline()))
        {
            int columnCount = 3;
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), columnCount, 10_000,
                                                       scratch.space().capacity());

            int rows = 200; // ~3 KB each -> spills past one 256 KiB block
            List<byte[][]> expected = new ArrayList<>(rows);
            for (int r = 0; r < rows; r++)
            {
                byte[] c0 = pattern(1_000, r);
                byte[] c1 = pattern(1_500, r + 7);
                byte[] c2 = pattern(500, r + 13);
                expected.add(new byte[][]{ c0, c1, c2 });
                buffer.appendRow(row(c0, c1, c2), noNulls(columnCount), r);
            }

            assertEquals(rows, buffer.getRowCount());
            for (int r = 0; r < rows; r++)
            {
                List<byte[]> got = buffer.extractRow(r);
                assertArrayEquals("row " + r + " col 0", expected.get(r)[0], got.get(0));
                assertArrayEquals("row " + r + " col 1", expected.get(r)[1], got.get(1));
                assertArrayEquals("row " + r + " col 2", expected.get(r)[2], got.get(2));
            }
        }
    }

    /**
     * The off-heap sort index permutes a row order with O(1) 12-byte entry swaps; the payload never
     * moves.  After a swap the entry at a position carries the pointer of the row placed there, and
     * reading through the position returns that row's unchanged bytes.
     */
    @Test
    public void orderIndexSwapPermutesWithoutMovingPayload() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(256 * 1024, deadline()))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());
            for (int r = 0; r < 5; r++)
                buffer.appendRow(row(pattern(16, r)), noNulls(1), r);

            // Identity before any swap: position p holds row p, and each row reads back its pattern.
            long[] origPointer = new long[5];
            for (int p = 0; p < 5; p++)
            {
                origPointer[p] = buffer.pointerAt(p);
                assertArrayEquals(pattern(16, p), buffer.extractRow(p).get(0));
            }

            buffer.swapIndex(0, 4);
            buffer.swapIndex(1, 3);

            // The entries permuted: each position now carries the pointer it was swapped to.
            assertEquals(origPointer[4], buffer.pointerAt(0));
            assertEquals(origPointer[3], buffer.pointerAt(1));
            assertEquals(origPointer[2], buffer.pointerAt(2));
            assertEquals(origPointer[1], buffer.pointerAt(3));
            assertEquals(origPointer[0], buffer.pointerAt(4));

            // The payload did not move: reading through the permutation returns the original rows.
            assertArrayEquals(pattern(16, 4), buffer.extractRow(0).get(0));
            assertArrayEquals(pattern(16, 3), buffer.extractRow(1).get(0));
            assertArrayEquals(pattern(16, 2), buffer.extractRow(2).get(0));
            assertArrayEquals(pattern(16, 1), buffer.extractRow(3).get(0));
            assertArrayEquals(pattern(16, 0), buffer.extractRow(4).get(0));
        }
    }

    /**
     * Each row's group hash round-trips, keyed by row index and unaffected by an order swap.
     */
    @Test
    public void groupHashRoundTrips() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(256 * 1024, deadline()))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, 100,
                                                       scratch.space().capacity());
            buffer.appendRow(row(pattern(8, 0)), noNulls(1), 111);
            buffer.appendRow(row(pattern(8, 1)), noNulls(1), 222);
            buffer.appendRow(row(pattern(8, 2)), noNulls(1), 333);

            assertEquals(111, buffer.getGroupHash(0));
            assertEquals(222, buffer.getGroupHash(1));
            assertEquals(333, buffer.getGroupHash(2));

            // A sort swap permutes the off-heap index, not the row-keyed group hash.
            buffer.swapIndex(0, 2);
            assertEquals(111, buffer.getGroupHash(0));
            assertEquals(333, buffer.getGroupHash(2));
        }
    }

    /**
     * A null column encodes with the NULL_LEN sentinel: isNull reports true and extractRow returns
     * null for that column, while present columns (including an empty one) still round-trip.
     */
    @Test
    public void nullAndEmptyColumnsEncodeDistinctly() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(256 * 1024, deadline()))
        {
            int columnCount = 3;
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), columnCount, 100,
                                                       scratch.space().capacity());

            byte[] present = pattern(20, 5);
            byte[] empty = new byte[0];
            List<byte[]> cols = new ArrayList<>(Arrays.asList(present, null, empty));
            boolean[] nulls = { false, true, false };
            buffer.appendRow(cols, nulls, 7);

            assertFalse("column 0 is present", buffer.isNull(0, 0));
            assertTrue("column 1 is null", buffer.isNull(0, 1));
            assertFalse("column 2 is present but empty", buffer.isNull(0, 2));

            List<byte[]> got = buffer.extractRow(0);
            assertArrayEquals(present, got.get(0));
            assertNull("null column reads back as null", got.get(1));
            assertArrayEquals(empty, got.get(2));
            assertEquals(0, got.get(2).length);
        }
    }
}
