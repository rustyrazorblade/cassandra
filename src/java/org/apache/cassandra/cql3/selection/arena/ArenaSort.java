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

/**
 * Sorts the rows of an {@link ArenaRowBuffer} in place by an {@link ArenaRowComparator}.
 *
 * <p>The sort moves only the 12-byte entries of the buffer's off-heap sort index (see
 * {@link ArenaRowBuffer#swapIndex}); the row payload never moves.  After the sort, sort position
 * {@code i} reads back with {@link ArenaRowBuffer#extractRow}.
 *
 * <p>A full sort is an introsort: quicksort with a median-of-three pivot, insertion sort for short
 * ranges, and heap sort when the recursion gets too deep.  With a limit below the row count, a bounded
 * max-heap keeps only the {@code limit} smallest rows, in O(n log k).  Neither is stable: rows that
 * compare equal keep an unspecified order.
 *
 * <p>The optional checkpoint runs at the start of the sort and then every {@link #CHECK_INTERVAL}
 * iterations of a linear loop, never on each compare.  A caller can use it to enforce a deadline or
 * a cancel by throwing from it; the exception propagates out of {@link #sort}.
 */
public final class ArenaSort
{
    /** How many loop iterations run between two checkpoint calls.  A power of two. */
    public static final int CHECK_INTERVAL = 1024;
    private static final int CHECK_MASK = CHECK_INTERVAL - 1;

    // Ranges at or below this width sort faster with insertion sort than with recursive partitioning.
    private static final int INSERTION_SORT_THRESHOLD = 16;

    private static final Runnable NO_CHECKPOINT = () -> {};

    private final ArenaRowBuffer buffer;
    private final ArenaRowComparator comparator;
    private final Runnable checkpoint;

    private ArenaSort(ArenaRowBuffer buffer, ArenaRowComparator comparator, Runnable checkpoint)
    {
        this.buffer = buffer;
        this.comparator = comparator;
        this.checkpoint = checkpoint == null ? NO_CHECKPOINT : checkpoint;
    }

    /**
     * Sort the buffer with no checkpoint.
     *
     * @see #sort(ArenaRowBuffer, ArenaRowComparator, int, Runnable)
     */
    public static void sort(ArenaRowBuffer buffer, ArenaRowComparator comparator, int limit)
    {
        sort(buffer, comparator, limit, null);
    }

    /**
     * Sort the buffer in place.
     *
     * @param buffer     the rows to sort; {@code comparator} must have been bound to it before any append
     * @param comparator compares two sort positions of {@code buffer}
     * @param limit      the number of leading rows the caller needs, or {@code <= 0} for all rows.  Only
     *                   positions {@code [0, min(limit, rowCount))} are in order afterwards.
     * @param checkpoint run at a fixed cadence during the sort; may be null
     */
    public static void sort(ArenaRowBuffer buffer, ArenaRowComparator comparator, int limit, Runnable checkpoint)
    {
        new ArenaSort(buffer, comparator, checkpoint).sortRows(limit);
    }

    private void sortRows(int limit)
    {
        checkpoint.run();
        int count = buffer.getRowCount();
        if (count < 2)
            return;

        // Top-K is only worth it when the caller wants strictly fewer rows than are buffered.
        if (limit > 0 && limit < count)
        {
            selectTopK(limit, count);
            return;
        }

        int depthLimit = 2 * (31 - Integer.numberOfLeadingZeros(count)); // 2 * floor(log2(count))
        introSort(0, count - 1, depthLimit);
    }

    /**
     * Leave the {@code k} smallest of {@code n} rows in positions {@code [0, k)}, in ascending order.
     * Positions {@code [0, k)} hold a max-heap, so the root is the largest row kept so far; a smaller
     * row evicts it.
     */
    private void selectTopK(int k, int n)
    {
        // appendRow left the index in append order, so position p maps to row p here.
        for (int start = (k >>> 1) - 1; start >= 0; start--)
            siftDown(0, start, k);

        for (int r = k; r < n; r++)
        {
            if (((r - k) & CHECK_MASK) == 0)
                checkpoint.run();
            if (comparator.compare(r, 0) < 0)
            {
                buffer.copyIndex(0, r);
                siftDown(0, 0, k);
            }
        }

        // Heap sort the k kept rows so positions [0, k) read in ascending order.
        for (int end = k - 1; end > 0; end--)
        {
            swap(0, end);
            siftDown(0, 0, end);
        }
    }

    private int cmp(int positionA, int positionB)
    {
        return comparator.compare(positionA, positionB);
    }

    private void swap(int positionA, int positionB)
    {
        buffer.swapIndex(positionA, positionB);
    }

    private void introSort(int low, int high, int depthLimit)
    {
        while (high - low >= INSERTION_SORT_THRESHOLD)
        {
            // Each partition step does O(range) work, so one checkpoint per step is off the compare path.
            checkpoint.run();
            if (depthLimit == 0)
            {
                heapSort(low, high);
                return;
            }
            depthLimit--;

            int pivotIndex = partition(low, high);

            // Recurse into the smaller side and loop on the larger side, so the recursion depth stays
            // O(log n) whatever the pivot quality.
            if (pivotIndex - low < high - pivotIndex)
            {
                introSort(low, pivotIndex - 1, depthLimit);
                low = pivotIndex + 1;
            }
            else
            {
                introSort(pivotIndex + 1, high, depthLimit);
                high = pivotIndex - 1;
            }
        }
        insertionSort(low, high);
    }

    private void insertionSort(int low, int high)
    {
        for (int i = low + 1; i <= high; i++)
        {
            for (int j = i; j > low && cmp(j, j - 1) < 0; j--)
            {
                swap(j, j - 1);
            }
        }
    }

    /**
     * Lomuto partition around a median-of-three pivot.  The median of the low, middle, and high slots
     * avoids the O(n^2) behaviour a fixed pivot shows on already-sorted input.
     */
    private int partition(int low, int high)
    {
        int mid = low + ((high - low) >>> 1);

        // Order low <= mid <= high, so the median lands at mid.
        if (cmp(mid, low) < 0)
            swap(mid, low);
        if (cmp(high, low) < 0)
            swap(high, low);
        if (cmp(high, mid) < 0)
            swap(high, mid);

        // Move the median to the high position to use as the pivot.
        swap(mid, high);
        int pivot = high;
        int i = low - 1;

        for (int j = low; j < high; j++)
        {
            if (cmp(j, pivot) <= 0)
            {
                i++;
                swap(i, j);
            }
        }

        swap(i + 1, high);
        return i + 1;
    }

    private void heapSort(int low, int high)
    {
        int n = high - low + 1;

        for (int start = (n >>> 1) - 1; start >= 0; start--)
        {
            if ((start & CHECK_MASK) == 0)
                checkpoint.run();
            siftDown(low, start, n);
        }

        for (int end = n - 1; end > 0; end--)
        {
            if ((end & CHECK_MASK) == 0)
                checkpoint.run();
            swap(low, low + end);
            siftDown(low, 0, end);
        }
    }

    private void siftDown(int low, int start, int size)
    {
        int root = start;
        while (true)
        {
            int child = 2 * root + 1;
            if (child >= size)
                break;
            if (child + 1 < size && cmp(low + child, low + child + 1) < 0)
                child++;
            if (cmp(low + root, low + child) < 0)
            {
                swap(low + root, low + child);
                root = child;
            }
            else
            {
                break;
            }
        }
    }
}
