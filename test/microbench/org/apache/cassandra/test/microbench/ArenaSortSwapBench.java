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
 * PATCH B before/after: the ORDER BY sort swap, off-heap slot swap versus on-heap order-index swap.
 *
 * <p>This is the measurement that gates the commit.  It isolates the ONE variable Patch B changes:
 * where the sort directory lives and how the sort moves rows.
 * <ul>
 *   <li>BEFORE ({@link #sortOffHeapSlotSwap}) models the old buffer (HEAD 6232fb4328): a contiguous
 *       OFF-HEAP directory of fixed 24-byte slots (payloadOffset(long) + len(int) + hash(int) +
 *       one null-flag long).  A sort swap copies a whole slot with three {@code MemorySegment.copy}
 *       calls through an on-heap temp.  A comparison reads the row's payload offset from the
 *       off-heap slot, then the 8-byte key from the payload.</li>
 *   <li>AFTER ({@link #sortOnHeapOrderSwap}) models layout (B): an ON-HEAP {@code int[] order}
 *       permutation.  A sort swap is an O(1) integer swap.  A comparison reads the row's payload
 *       offset from an on-heap {@code long[]}, then the same 8-byte key from the payload.</li>
 * </ul>
 *
 * <p>Both variants sort the SAME rows by the SAME 8-byte keys, over the SAME contiguous off-heap
 * payload, with the same introsort-free heapsort.  Only the swap and the directory access differ,
 * so the delta is the swap cost, not the read path.  Each invocation resets its directory to the
 * unsorted order in {@link Level#Invocation} setup, which JMH excludes from the timed body, so the
 * reset never counts against either variant.
 *
 * <p>Row counts include 1,000,000, where per-swap cost dominates the sort.
 *
 * <p>Run manually (no wired ant target on this branch):
 * {@code java -cp <cp> org.openjdk.jmh.Main ArenaSortSwapBench}
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2)
@State(Scope.Benchmark)
public class ArenaSortSwapBench
{
    // Projected row: three int-ish columns, each a 4-byte length prefix + 8 bytes.
    private static final int ROW_BYTES = 3 * (4 + 8);
    // Old off-heap slot: payloadOffset(long) + len(int) + hash(int) + one null-flag long.
    private static final int SLOT_SIZE = 8 + 4 + 4 + 8;

    @Param({ "100000", "1000000" })
    int rowCount;

    private Arena arena;

    // Shared contiguous payload; each row's 8-byte sort key sits at rowStart + 4.
    private MemorySegment payload;

    // BEFORE: off-heap directory of slots, plus a pristine template to reset from.
    private MemorySegment dir;
    private MemorySegment dirTemplate;
    private byte[] slotTemp;

    // AFTER: on-heap order permutation, reset from an identity template.
    private long[] rowStart;
    private int[] order;
    private int[] identityOrder;

    @Setup(Level.Trial)
    public void setupTrial()
    {
        arena = Arena.ofShared();
        payload = arena.allocate((long) rowCount * ROW_BYTES);

        dir = arena.allocate((long) rowCount * SLOT_SIZE);
        dirTemplate = arena.allocate((long) rowCount * SLOT_SIZE);
        slotTemp = new byte[SLOT_SIZE];

        rowStart = new long[rowCount];
        identityOrder = new int[rowCount];
        order = new int[rowCount];

        long x = 0x9E3779B97F4A7C15L;
        for (int r = 0; r < rowCount; r++)
        {
            long start = (long) r * ROW_BYTES;
            rowStart[r] = start;
            identityOrder[r] = r;

            // Pseudo-random 8-byte key, so sorted order differs from insertion order.
            x ^= x << 13; x ^= x >>> 7; x ^= x << 17;
            payload.set(ValueLayout.JAVA_LONG_UNALIGNED, start + 4, x);

            // Pristine slot for row r: payloadOffset then len/hash/null-flag (unused by the sort).
            long slotOff = (long) r * SLOT_SIZE;
            dirTemplate.set(ValueLayout.JAVA_LONG_UNALIGNED, slotOff, start);
            dirTemplate.set(ValueLayout.JAVA_INT_UNALIGNED, slotOff + 8, 8);
            dirTemplate.set(ValueLayout.JAVA_INT_UNALIGNED, slotOff + 12, (int) x);
            dirTemplate.set(ValueLayout.JAVA_LONG_UNALIGNED, slotOff + 16, 0L);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown()
    {
        arena.close();
    }

    // ---- BEFORE: off-heap slot swap -------------------------------------------------------------

    @Setup(Level.Invocation)
    public void resetBefore()
    {
        // Restore the unsorted slot order.  Excluded from the timed body by JMH.
        MemorySegment.copy(dirTemplate, 0, dir, 0, (long) rowCount * SLOT_SIZE);
        System.arraycopy(identityOrder, 0, order, 0, rowCount);
    }

    @Benchmark
    public void sortOffHeapSlotSwap(Blackhole bh)
    {
        int n = rowCount;
        for (int i = (n >>> 1) - 1; i >= 0; i--)
            siftDownSlot(i, n);
        for (int end = n - 1; end > 0; end--)
        {
            swapSlot(0, end);
            siftDownSlot(0, end);
        }
        bh.consume(slotKey(0));
        bh.consume(slotKey(n - 1));
    }

    private void siftDownSlot(int root, int end)
    {
        while (true)
        {
            int child = 2 * root + 1;
            if (child >= end)
                break;
            if (child + 1 < end && slotKey(child + 1) > slotKey(child))
                child++;
            if (slotKey(root) >= slotKey(child))
                break;
            swapSlot(root, child);
            root = child;
        }
    }

    /** Read the sort key of the slot at directory index i: off-heap slot offset, then payload key. */
    private long slotKey(int i)
    {
        long payloadOffset = dir.get(ValueLayout.JAVA_LONG_UNALIGNED, (long) i * SLOT_SIZE);
        return payload.get(ValueLayout.JAVA_LONG_UNALIGNED, payloadOffset + 4);
    }

    /** Swap two slots by copying the whole slot record off-heap, through an on-heap temp. */
    private void swapSlot(int a, int b)
    {
        long offA = (long) a * SLOT_SIZE;
        long offB = (long) b * SLOT_SIZE;
        MemorySegment.copy(dir, ValueLayout.JAVA_BYTE, offA, slotTemp, 0, SLOT_SIZE);
        MemorySegment.copy(dir, offB, dir, offA, SLOT_SIZE);
        MemorySegment.copy(slotTemp, 0, dir, ValueLayout.JAVA_BYTE, offB, SLOT_SIZE);
    }

    // ---- AFTER: on-heap order-index swap --------------------------------------------------------

    @Benchmark
    public void sortOnHeapOrderSwap(Blackhole bh)
    {
        int n = rowCount;
        int[] ord = order; // reset to identity in resetBefore()
        for (int i = (n >>> 1) - 1; i >= 0; i--)
            siftDownOrder(ord, i, n);
        for (int end = n - 1; end > 0; end--)
        {
            int tmp = ord[0]; ord[0] = ord[end]; ord[end] = tmp;
            siftDownOrder(ord, 0, end);
        }
        bh.consume(orderKey(ord[0]));
        bh.consume(orderKey(ord[n - 1]));
    }

    private void siftDownOrder(int[] ord, int root, int end)
    {
        while (true)
        {
            int child = 2 * root + 1;
            if (child >= end)
                break;
            if (child + 1 < end && orderKey(ord[child + 1]) > orderKey(ord[child]))
                child++;
            if (orderKey(ord[root]) >= orderKey(ord[child]))
                break;
            int tmp = ord[root]; ord[root] = ord[child]; ord[child] = tmp;
            root = child;
        }
    }

    /** Read the sort key of row: on-heap row offset, then payload key. */
    private long orderKey(int row)
    {
        return payload.get(ValueLayout.JAVA_LONG_UNALIGNED, rowStart[row] + 4);
    }
}
