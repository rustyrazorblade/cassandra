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
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.List;

/**
 * Off-heap row buffer over a lease's segmented (block-list) space.
 *
 * <p>The off-heap blocks hold PAYLOADS ONLY.  Each row is a self-describing record: for every
 * column a 4-byte length prefix followed by that many data bytes.  A length prefix of {@code -1}
 * marks a null column (no data bytes); {@code 0} marks a present but empty value.  A record carries
 * no directory metadata, so the record is fully described by its own bytes.
 *
 * <p>Rows are placed STRADDLE-FREE: if a record does not fit the tail of the current block, the
 * whole record bumps to the start of the next block.  This wastes the small block tail but keeps
 * every record, and therefore every column read, inside a single block.  A composite slice never
 * has to stitch bytes across two blocks.  A single record larger than one block cannot be placed;
 * that is a hard limit of straddle-free placement and is reported as a capacity breach.
 *
 * <p>The sort directory is ON-HEAP, not off-heap.  Three arrays, one entry per row, indexed by the
 * row's append position:
 * <ul>
 *   <li>{@code rowStart} the record's logical offset in the lease;</li>
 *   <li>{@code groupHashes} the row's group hash;</li>
 *   <li>{@code order} the sort permutation.  {@code order[p]} is the row index at sort position
 *       {@code p}.  Sorting swaps entries of {@code order} (O(1) integer swaps); it never moves the
 *       off-heap payload.</li>
 * </ul>
 * The arrays grow by doubling, capped at {@code maxRows}, so a small result never allocates the
 * whole cap and no per-row reallocation occurs.
 */
final class ArenaRowBuffer
{
    private static final int BYTES_PER_LENGTH_PREFIX = 4;
    private static final int NULL_LEN = -1; // length prefix that marks a null column

    private final ArenaScratchPool.Lease lease;
    private final int columnCount;
    private final int maxRows;
    private final long capacity;
    private final int blockSize;

    // On-heap sort directory, grown by doubling up to maxRows.
    private long[] rowStart;
    private int[] groupHashes;
    private int[] order;

    private long payloadUsed;
    private int rowCount;

    ArenaRowBuffer(ArenaScratchPool.Lease lease, int columnCount, int maxRows)
    {
        this.lease = lease;
        this.columnCount = columnCount;
        this.maxRows = maxRows;
        this.capacity = lease.capacity();
        this.blockSize = lease.blockSize();

        int initial = Math.min(maxRows, 16);
        this.rowStart = new long[initial];
        this.groupHashes = new int[initial];
        this.order = new int[initial];

        this.payloadUsed = 0;
        this.rowCount = 0;
    }

    /**
     * Grow the on-heap directory arrays so they hold at least {@code needed} entries.  Doubles, but
     * never past {@code maxRows}.  {@code appendRow} enforces {@code rowCount < maxRows}, so
     * {@code needed} is always &lt;= maxRows and the new capacity always covers it.
     */
    private void ensureDirectoryCapacity(int needed)
    {
        if (needed <= rowStart.length)
            return;

        int newCap = Math.min(maxRows, Math.max(needed, rowStart.length * 2));
        rowStart = Arrays.copyOf(rowStart, newCap);
        groupHashes = Arrays.copyOf(groupHashes, newCap);
        order = Arrays.copyOf(order, newCap);
    }

    /**
     * Append a row to the buffer, placing its record straddle-free.
     */
    void appendRow(List<byte[]> rowBytes, boolean[] nullFlags, int groupHash) throws ArenaCapacityException
    {
        if (rowCount >= maxRows)
        {
            throw new ArenaCapacityException(
                String.format("Arena row limit exceeded: %d rows (max %d, adjust cassandra.cql.arena_aggregation.max_rows)",
                              rowCount + 1, maxRows));
        }

        // A record = per column (4-byte length prefix + data bytes); null columns carry no data.
        long recordSize = 0;
        for (int i = 0; i < columnCount; i++)
        {
            recordSize += BYTES_PER_LENGTH_PREFIX;
            byte[] colBytes = rowBytes.get(i);
            if (!nullFlags[i] && colBytes != null)
                recordSize += colBytes.length;
        }

        // Straddle-free placement needs every record to fit inside one block.  A record wider than a
        // block cannot be placed; report it as a capacity breach rather than corrupt the layout.
        if (recordSize > blockSize)
        {
            throw new ArenaCapacityException(
                String.format("Arena row too large: row %d needs %d bytes but a single row must fit one %d-byte block " +
                              "(segmented arena buffer places rows straddle-free)",
                              rowCount + 1, recordSize, blockSize));
        }

        // If the record would cross the current block tail, bump it to the start of the next block.
        long offsetInBlock = payloadUsed & (blockSize - 1L);
        if (offsetInBlock + recordSize > blockSize)
            payloadUsed += (blockSize - offsetInBlock);

        if (payloadUsed + recordSize > capacity)
        {
            throw new ArenaCapacityException(
                String.format("Query arena limit exceeded: row %d needs %d bytes but only %d remain in the lease " +
                              "(adjust cassandra.cql.arena_aggregation.max_query_bytes)",
                              rowCount + 1, recordSize, capacity - payloadUsed));
        }

        long recordStart = payloadUsed;
        long writePos = payloadUsed;

        for (int i = 0; i < columnCount; i++)
        {
            byte[] colBytes = rowBytes.get(i);
            boolean isNull = nullFlags[i] || colBytes == null;
            int len = isNull ? NULL_LEN : colBytes.length;

            MemorySegment lenSeg = lease.slice(writePos, BYTES_PER_LENGTH_PREFIX);
            lenSeg.set(ValueLayout.JAVA_INT_UNALIGNED, 0, len);
            writePos += BYTES_PER_LENGTH_PREFIX;

            if (!isNull && len > 0)
            {
                MemorySegment dataSeg = lease.slice(writePos, len);
                MemorySegment.copy(colBytes, 0, dataSeg, ValueLayout.JAVA_BYTE, 0, len);
                writePos += len;
            }
        }

        ensureDirectoryCapacity(rowCount + 1);
        rowStart[rowCount] = recordStart;
        groupHashes[rowCount] = groupHash;
        order[rowCount] = rowCount; // identity until the sort permutes it
        payloadUsed = recordStart + recordSize;
        rowCount++;
    }

    /**
     * The logical offset of column {@code columnIndex}'s length prefix within row {@code row}.
     * Walks the self-describing record from its start.
     */
    long columnPrefixOffset(int row, int columnIndex)
    {
        long pos = rowStart[row];
        for (int i = 0; i < columnIndex; i++)
        {
            int len = readLen(pos);
            pos += BYTES_PER_LENGTH_PREFIX + (len < 0 ? 0 : len);
        }
        return pos;
    }

    private int readLen(long pos)
    {
        return lease.getInt(pos);
    }

    boolean isNull(int row, int columnIndex)
    {
        return readLen(columnPrefixOffset(row, columnIndex)) < 0;
    }

    /**
     * The value length of the column whose length prefix sits at {@code prefixOffset}, or {@code -1}
     * if that column is null.  Reads only the prefix, allocating nothing.  Hot sort-compare path:
     * pair with {@link #columnPrefixOffset} and {@link #copyColumnData} to read a column in a single
     * walk of the record without slicing.
     */
    int lengthAt(long prefixOffset)
    {
        return readLen(prefixOffset);
    }

    /**
     * Copy a column's {@code len} value bytes (the bytes after its length prefix at
     * {@code prefixOffset}) into {@code dst}, straight off the backing segment with no allocation.
     * The caller must have read {@code len} via {@link #lengthAt} and sized {@code dst} to hold it.
     */
    void copyColumnData(long prefixOffset, int len, byte[] dst)
    {
        if (len > 0)
            lease.copyTo(prefixOffset + BYTES_PER_LENGTH_PREFIX, len, dst, 0);
    }

    MemorySegment getColumnSlice(int row, int columnIndex)
    {
        long prefix = columnPrefixOffset(row, columnIndex);
        int len = readLen(prefix);
        if (len < 0)
            return MemorySegment.NULL;

        return lease.slice(prefix + BYTES_PER_LENGTH_PREFIX, len);
    }

    List<byte[]> extractRow(int row)
    {
        byte[][] result = new byte[columnCount][];
        long pos = rowStart[row];

        for (int i = 0; i < columnCount; i++)
        {
            int len = readLen(pos);
            pos += BYTES_PER_LENGTH_PREFIX;

            if (len < 0)
            {
                result[i] = null; // null column
            }
            else if (len == 0)
            {
                result[i] = new byte[0];
            }
            else
            {
                result[i] = new byte[len];
                MemorySegment dataSeg = lease.slice(pos, len);
                MemorySegment.copy(dataSeg, ValueLayout.JAVA_BYTE, 0, result[i], 0, len);
                pos += len;
            }
        }

        // Arrays.asList (not List.of) because a projected column value may be null.
        return Arrays.asList(result);
    }

    int getRowCount()
    {
        return rowCount;
    }

    /**
     * The row index at sort position {@code position}.  Before any sort this is the identity, so
     * position and row index coincide.
     */
    int orderAt(int position)
    {
        return order[position];
    }

    /**
     * Swap two sort positions.  This is an O(1) integer swap on the on-heap permutation; it never
     * touches the off-heap payload.
     */
    void swapOrder(int positionA, int positionB)
    {
        int tmp = order[positionA];
        order[positionA] = order[positionB];
        order[positionB] = tmp;
    }

    /**
     * Place row index {@code rowIndex} at sort position {@code position} in the on-heap permutation.
     * Used by the bounded top-K selection to evict the heap root when a smaller row arrives; it never
     * touches the off-heap payload.
     */
    void setOrder(int position, int rowIndex)
    {
        order[position] = rowIndex;
    }

    int getGroupHash(int row)
    {
        return groupHashes[row];
    }

    /**
     * The logical offset of a row's record within the lease.  Test-only, to assert straddle-free
     * placement (a bumped row starts on a block boundary).
     */
    long rowLogicalOffset(int row)
    {
        return rowStart[row];
    }
}
