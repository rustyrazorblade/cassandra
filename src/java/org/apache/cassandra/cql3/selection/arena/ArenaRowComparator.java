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

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.cassandra.db.marshal.AbstractType;

/**
 * Compares two rows by key columns using type-aware comparison.
 * Implements null-first ordering and handles REVERSED via argument swap.
 *
 * <p>The arguments are ROW indices into {@link ArenaRowBuffer}, not sort positions.  The sort
 * dereferences the on-heap {@code order} permutation before calling compare, so this class reads
 * the key columns of the two rows directly off the backing segment.
 *
 * <p>The introsort runs O(n log n) compares, so the compare path must not allocate.  Each row's
 * column bytes are copied straight off the backing segment into two reusable on-heap scratch
 * arrays (grown on demand, never per compare) and presented to {@link AbstractType#compare} as
 * heap {@link ByteBuffer}s of exactly the value length.  This keeps the per-column type semantics
 * unchanged while removing the per-compare off-heap wrapper allocation (the {@code DirectByteBuffer}
 * from {@code MemorySegment.asByteBuffer} and the {@code NativeMemorySegmentImpl} from slicing).
 * The scratch is reused unsynchronized because the sort is single-threaded: one introsort per
 * operator invocation, one comparator instance per operator.
 */
final class ArenaRowComparator
{
    private final ArenaRowBuffer buffer;

    // Sort-key metadata held as primitive arrays (types stay objects) so the hot compare() loop
    // indexes flat arrays instead of walking boxed Lists.  Converted once in the constructor; the
    // field count/order semantics are identical to the incoming Lists.
    private final int[] keyColumnIndices;
    private final AbstractType<?>[] keyColumnTypes;
    private final boolean[] keyColumnReversed;

    // Reusable scratch for the two rows under comparison.  A ByteBuffer is wrapped over each array
    // once and re-wrapped only when the array grows to hold a wider value.
    private byte[] scratchA = new byte[64];
    private byte[] scratchB = new byte[64];
    private ByteBuffer bufA = ByteBuffer.wrap(scratchA);
    private ByteBuffer bufB = ByteBuffer.wrap(scratchB);

    ArenaRowComparator(ArenaRowBuffer buffer,
                       List<Integer> keyColumnIndices,
                       List<AbstractType<?>> keyColumnTypes,
                       List<Boolean> keyColumnReversed)
    {
        this.buffer = buffer;

        // De-box the sort-key metadata into primitive arrays once, preserving field count and order.
        int keyCount = keyColumnIndices.size();
        this.keyColumnIndices = new int[keyCount];
        this.keyColumnTypes = new AbstractType<?>[keyCount];
        this.keyColumnReversed = new boolean[keyCount];
        for (int i = 0; i < keyCount; i++)
        {
            this.keyColumnIndices[i] = keyColumnIndices.get(i);
            this.keyColumnTypes[i] = keyColumnTypes.get(i);
            this.keyColumnReversed[i] = keyColumnReversed.get(i);
        }
    }

    /**
     * Compare two rows by their key columns.
     *
     * @param rowA first row index
     * @param rowB second row index
     * @return comparison result following standard Comparator contract
     */
    int compare(int rowA, int rowB)
    {
        for (int i = 0; i < keyColumnIndices.length; i++)
        {
            int columnIndex = keyColumnIndices[i];
            AbstractType<?> type = keyColumnTypes[i];
            boolean reversed = keyColumnReversed[i];

            // One walk per row reaches the column's length prefix; the length tells us null-ness and
            // how many value bytes to copy, all without slicing the backing segment.
            long prefixA = buffer.columnPrefixOffset(rowA, columnIndex);
            long prefixB = buffer.columnPrefixOffset(rowB, columnIndex);
            int lenA = buffer.lengthAt(prefixA);
            int lenB = buffer.lengthAt(prefixB);

            boolean aNull = lenA < 0;
            boolean bNull = lenB < 0;

            // Null-first: null < non-null
            if (aNull && bNull)
                continue;
            if (aNull)
                return -1;
            if (bNull)
                return 1;

            // Both non-null: copy the value bytes into reusable scratch, present as heap ByteBuffers
            // of exactly the value length, then compare with the unchanged per-column type semantics.
            ByteBuffer aBuf = read(true, prefixA, lenA);
            ByteBuffer bBuf = read(false, prefixB, lenB);

            // Reverse by argument swap, not result negation
            int cmp = reversed ? type.compare(bBuf, aBuf) : type.compare(aBuf, bBuf);

            if (cmp != 0)
                return cmp;
        }

        return 0;
    }

    /**
     * Copy a column's {@code len} value bytes into the reusable scratch for slot A ({@code first} true)
     * or slot B, and return a heap {@link ByteBuffer} positioned at 0 with limit {@code len}.  Grows
     * the backing array (and re-wraps its ByteBuffer) only when a value is wider than the current
     * scratch, so a steady-state compare allocates nothing.
     */
    private ByteBuffer read(boolean first, long prefixOffset, int len)
    {
        byte[] scratch = first ? scratchA : scratchB;
        if (len > scratch.length)
        {
            scratch = new byte[Math.max(len, scratch.length * 2)];
            if (first)
            {
                scratchA = scratch;
                bufA = ByteBuffer.wrap(scratch);
            }
            else
            {
                scratchB = scratch;
                bufB = ByteBuffer.wrap(scratch);
            }
        }

        buffer.copyColumnData(prefixOffset, len, scratch);

        ByteBuffer buf = first ? bufA : bufB;
        buf.clear();      // position 0, limit = capacity
        buf.limit(len);   // expose exactly the value bytes
        return buf;
    }
}
