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
package org.apache.cassandra.test.microbench;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Block-size sweep for the PATCH B segmented arena buffer, layout (B).
 *
 * <p>Layout (B): the off-heap block list holds PAYLOADS ONLY.  The sort directory is an on-heap
 * {@code int[] order} permutation.  Sort swaps are O(1) integer swaps on {@code order}; each
 * comparison reads the sort-key column of two rows through the per-block slice path
 * ({@code blockIndex = k >>> shift}, {@code offsetInBlock = k & mask}).  Rows are placed
 * straddle-free: a row that does not fit the current block tail bumps to the next block, so every
 * read stays inside one segment.
 *
 * <p>The block size trades two costs against each other.  Smaller blocks cut the internal
 * fragmentation from straddle-free bumping (the setup logs tail waste per block size).  Larger
 * blocks cut the number of distinct block-boundary lookups during the sort.  This sweep measures
 * both the append path and the layout-(B) order-index SORT path (the path we care about for
 * ORDER BY) so the block size is picked on evidence, not by guess.
 *
 * <p>Run manually (no wired ant target on this branch):
 * {@code java -cp <cp> org.openjdk.jmh.Main ArenaBlockSizeSweepBench}
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 2, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@State(Scope.Benchmark)
public class ArenaBlockSizeSweepBench
{
    // Total off-heap capacity is fixed across block sizes so the comparison is fair.
    private static final long TOTAL_BYTES = 128L * 1024 * 1024;

    // Representative projected row: three int-ish columns, each a 4-byte length prefix + 8 bytes.
    private static final int ROW_BYTES = 3 * (4 + 8);

    @Param({ "65536", "262144", "1048576" }) // 64 KiB, 256 KiB, 1 MiB
    int blockSize;

    @Param({ "100000", "1000000" })
    int rowCount;

    private Arena arena;
    private MemorySegment[] blocks;
    private int shift;
    private long mask;
    private int blockCount;

    // Row logical offsets, filled by the placement pass and read by the sort path.
    private long[] rowOffset;
    private int placed;
    private byte[] payload;         // one row's bytes, reused as the append source

    // Layout (B) on-heap sort directory.  identityOrder is the fresh permutation template;
    // sortScratch is re-initialised from it each invocation so we measure the sort, not the alloc.
    private int[] identityOrder;
    private int[] sortScratch;

    @Setup(Level.Trial)
    public void setup()
    {
        shift = Integer.numberOfTrailingZeros(blockSize);
        mask = blockSize - 1L;
        blockCount = (int) (TOTAL_BYTES / blockSize);
        arena = Arena.ofShared();
        blocks = new MemorySegment[blockCount];
        for (int i = 0; i < blockCount; i++)
            blocks[i] = arena.allocate(blockSize);

        payload = new byte[ROW_BYTES];
        for (int i = 0; i < ROW_BYTES; i++)
            payload[i] = (byte) i;

        rowOffset = new long[rowCount];

        // Straddle-free placement pass.  This gives the sort path real per-row offsets, writes each
        // row's sort key into its block, and lets us log tail waste per block size.
        long cursor = 0;
        long wasted = 0;
        placed = 0;
        long x = 0x9E3779B97F4A7C15L;
        for (int r = 0; r < rowCount; r++)
        {
            long offInBlock = cursor & mask;
            if (offInBlock + ROW_BYTES > blockSize)
            {
                // Bump to the next block; the tail of the current block is wasted.
                long tail = blockSize - offInBlock;
                wasted += tail;
                cursor += tail;
            }
            if ((cursor >>> shift) >= blockCount)
                break; // capacity reached; benchmark still valid over the rows that fit
            rowOffset[r] = cursor;

            // Write a pseudo-random 8-byte sort key past the 4-byte length prefix, through the block.
            x ^= x << 13; x ^= x >>> 7; x ^= x << 17;
            long keyPos = cursor + 4;
            blocks[(int) (keyPos >>> shift)].set(ValueLayout.JAVA_LONG_UNALIGNED, keyPos & mask, x);

            cursor += ROW_BYTES;
            placed++;
        }

        identityOrder = new int[placed];
        for (int i = 0; i < placed; i++)
            identityOrder[i] = i;
        sortScratch = new int[placed];

        double wastePct = 100.0 * wasted / TOTAL_BYTES;
        System.out.printf("[sweep] blockSize=%d rowCount=%d placed=%d tailWaste=%d bytes (%.3f%% of pool)%n",
                          blockSize, rowCount, placed, wasted, wastePct);
    }

    @TearDown(Level.Trial)
    public void tearDown()
    {
        arena.close();
    }

    /** Append path: place every row straddle-free and write its payload through the block lookup. */
    @Benchmark
    public long append()
    {
        long cursor = 0;
        long sum = 0;
        for (int r = 0; r < rowOffset.length; r++)
        {
            long offInBlock = cursor & mask;
            if (offInBlock + ROW_BYTES > blockSize)
                cursor += (blockSize - offInBlock);
            int bi = (int) (cursor >>> shift);
            if (bi >= blockCount)
                break;
            MemorySegment.copy(payload, 0, blocks[bi], ValueLayout.JAVA_BYTE, cursor & mask, ROW_BYTES);
            sum += cursor;
            cursor += ROW_BYTES;
        }
        return sum;
    }

    /**
     * Layout-(B) ORDER BY path: heapsort the on-heap {@code order} permutation.  Swaps are O(1)
     * integer swaps on {@code order}; each comparison reads two rows' 8-byte sort keys through the
     * per-block slice path.  This is exactly the read pattern the block size affects.
     */
    @Benchmark
    public void sortOrderIndex(Blackhole bh)
    {
        int n = placed;
        int[] order = sortScratch;
        System.arraycopy(identityOrder, 0, order, 0, n); // fresh permutation, alloc excluded

        // Build the max-heap.
        for (int i = (n >>> 1) - 1; i >= 0; i--)
            siftDown(order, i, n);
        // Pop the max repeatedly, shrinking the heap; O(1) int swaps only.
        for (int end = n - 1; end > 0; end--)
        {
            int tmp = order[0]; order[0] = order[end]; order[end] = tmp;
            siftDown(order, 0, end);
        }

        bh.consume(order[0]);
        bh.consume(order[n - 1]);
    }

    private void siftDown(int[] order, int root, int end)
    {
        while (true)
        {
            int child = 2 * root + 1;
            if (child >= end)
                break;
            if (child + 1 < end && key(order[child + 1]) > key(order[child]))
                child++;
            if (key(order[root]) >= key(order[child]))
                break;
            int tmp = order[root]; order[root] = order[child]; order[child] = tmp;
            root = child;
        }
    }

    /** Read one row's 8-byte sort key through the per-block slice path (single-block read). */
    private long key(int row)
    {
        long k = rowOffset[row] + 4; // past the 4-byte length prefix
        return blocks[(int) (k >>> shift)].get(ValueLayout.JAVA_LONG_UNALIGNED, k & mask);
    }
}
