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

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.List;

import org.apache.cassandra.db.marshal.AbstractType;

/**
 * Compares two rows by key columns using type-aware comparison.
 * Implements null-first ordering and handles REVERSED via argument swap.
 *
 * <p>The arguments are ROW indices into {@link ArenaRowBuffer}, not sort positions.  The sort
 * dereferences the on-heap {@code order} permutation before calling compare, so this class reads
 * the key columns of the two rows directly through the per-block slice path.
 */
final class ArenaRowComparator
{
    private final ArenaRowBuffer buffer;
    private final List<Integer> keyColumnIndices;
    private final List<AbstractType<?>> keyColumnTypes;
    private final List<Boolean> keyColumnReversed;

    ArenaRowComparator(ArenaRowBuffer buffer,
                       List<Integer> keyColumnIndices,
                       List<AbstractType<?>> keyColumnTypes,
                       List<Boolean> keyColumnReversed)
    {
        this.buffer = buffer;
        this.keyColumnIndices = keyColumnIndices;
        this.keyColumnTypes = keyColumnTypes;
        this.keyColumnReversed = keyColumnReversed;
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
        for (int i = 0; i < keyColumnIndices.size(); i++)
        {
            int columnIndex = keyColumnIndices.get(i);
            AbstractType<?> type = keyColumnTypes.get(i);
            boolean reversed = keyColumnReversed.get(i);

            boolean aNull = buffer.isNull(rowA, columnIndex);
            boolean bNull = buffer.isNull(rowB, columnIndex);

            // Null-first: null < non-null
            if (aNull && bNull)
                continue;
            if (aNull)
                return -1;
            if (bNull)
                return 1;

            // Both non-null, extract byte slices and compare
            MemorySegment aSegment = buffer.getColumnSlice(rowA, columnIndex);
            MemorySegment bSegment = buffer.getColumnSlice(rowB, columnIndex);

            // Wrap as ByteBuffer for AbstractType.compare
            ByteBuffer aBuf = aSegment.asByteBuffer();
            ByteBuffer bBuf = bSegment.asByteBuffer();

            // Reverse by argument swap, not result negation
            int cmp = reversed ? type.compare(bBuf, aBuf) : type.compare(aBuf, bBuf);

            if (cmp != 0)
                return cmp;
        }

        return 0;
    }
}
