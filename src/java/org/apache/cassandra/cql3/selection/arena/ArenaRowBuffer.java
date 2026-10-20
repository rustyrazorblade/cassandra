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

import org.apache.cassandra.metrics.CepGuardrailMetrics;

/**
 * Off-heap row buffer over a scratch space's contiguous window memory.
 *
 * <p>The window holds PAYLOADS and the SORT INDEX in one contiguous run, growing from opposite ends:
 * <ul>
 *   <li>Payloads grow UP from offset 0.  Each row is a self-describing record: for every column a
 *       4-byte length prefix followed by that many data bytes.  A length prefix of {@code -1} marks a
 *       null column (no data bytes); {@code 0} marks a present but empty value.  A record carries no
 *       directory metadata, so the record is fully described by its own bytes.</li>
 *   <li>The sort index grows DOWN from the top of the window.  Each entry is 12 bytes: an 8-byte
 *       packed key prefix followed by a 4-byte row pointer (the record's offset in the window).  Entry
 *       for sort position {@code p} sits at {@code capacity - (p + 1) * 12}.  Sorting swaps 12-byte
 *       entries in place (see {@link #swapIndex}); it never moves the payload.</li>
 * </ul>
 * The two ends meet in the middle; a row is rejected before they collide, so no read is ambiguous.
 * The opposing bump needs no straddle handling because the window is one contiguous segment.
 *
 * <p>Rows are still placed STRADDLE-FREE within the payload region: if a record does not fit the tail
 * of the current 256 KiB block, the whole record bumps to the start of the next block.  This keeps
 * every record, and therefore every column read, inside one block and cache-friendly.  A single record
 * larger than one block cannot be placed; that is a hard limit reported as a capacity breach.
 *
 * <p>The row POINTER width is 4 bytes, so one resident sort is capped at 4 GiB of payload by design;
 * a larger operation spills.  The comparator (see {@link ArenaRowComparator}) owns the ENCODING of the
 * packed prefix and the compare; this buffer owns the PHYSICAL entry (its 12-byte width and its
 * placement in the window).  When no comparator is bound, the prefix slot stays zero and the index is
 * pointer-only, which is enough for the buffer-direct tests that never sort.
 *
 * <p>The only remaining on-heap array is {@code groupHashes}, one {@code int} per row keyed by append
 * order, grown by doubling up to {@code maxRows}.  It is not part of the sort index; a sort permutes
 * the off-heap index, not this array.
 */
public final class ArenaRowBuffer
{
    private static final int BYTES_PER_LENGTH_PREFIX = 4;
    private static final int NULL_LEN = -1; // length prefix that marks a null column

    // Off-heap sort-index entry: an 8-byte packed prefix then a 4-byte row pointer.  The prefix slot is
    // always a full long (the comparator left-aligns a narrower prefix into it), so the entry width is
    // fixed at 12 bytes and does not leak the prefix-width knob.
    static final int PREFIX_BYTES = Long.BYTES;
    static final int POINTER_BYTES = Integer.BYTES;
    static final int INDEX_ENTRY_BYTES = PREFIX_BYTES + POINTER_BYTES;

    private final ArenaScratchPool.ScratchSpace space;
    private final SpillHandler spillHandler;
    private final int columnCount;
    private final int maxRows;
    private final long capacity;
    private final long perQueryCapBytes;
    private final int blockSize;

    // The comparator that encodes the packed prefix for each row, bound after construction.  Null in
    // the buffer-direct tests that never sort; then the prefix slot stays zero.
    private ArenaRowComparator index;

    // On-heap group-hash array, keyed by append order, grown by doubling up to maxRows.
    private int[] groupHashes;

    private long payloadUsed;
    private int rowCount;

    public ArenaRowBuffer(ArenaScratchPool.ScratchSpace space,
                          SpillHandler spillHandler,
                          int columnCount,
                          int maxRows,
                          long perQueryCapBytes)
    {
        this.space = space;
        this.spillHandler = spillHandler;
        this.columnCount = columnCount;
        this.maxRows = maxRows;
        this.capacity = space.capacity();
        this.perQueryCapBytes = Math.min(perQueryCapBytes, capacity);
        this.blockSize = space.blockSize();

        int initial = Math.min(maxRows, 16);
        this.groupHashes = new int[initial];

        this.payloadUsed = 0;
        this.rowCount = 0;
    }

    /**
     * Bind the comparator that encodes the packed key prefix for each appended row.  Call once, before
     * any {@link #appendRow}.  The query path binds it; the buffer-direct tests that never sort leave it
     * unbound and the prefix slot stays zero.
     */
    public void bindIndex(ArenaRowComparator index)
    {
        this.index = index;
    }

    /**
     * Grow the on-heap group-hash array so it holds at least {@code needed} entries.  Doubles, but
     * never past {@code maxRows}.  {@code appendRow} enforces {@code rowCount < maxRows}, so
     * {@code needed} is always &lt;= maxRows and the new capacity always covers it.
     */
    private void ensureGroupHashCapacity(int needed)
    {
        if (needed <= groupHashes.length)
            return;

        int newCap = Math.min(maxRows, Math.max(needed, groupHashes.length * 2));
        groupHashes = Arrays.copyOf(groupHashes, newCap);
    }

    /**
     * The window offset of the 12-byte sort-index entry for sort position {@code position}.  Entries
     * grow down from the top of the window.
     */
    private long entryOffset(int position)
    {
        return capacity - (long) (position + 1) * INDEX_ENTRY_BYTES;
    }

    /**
     * Append a row to the buffer, placing its record straddle-free and writing its sort-index entry.
     */
    public void appendRow(List<byte[]> rowBytes, boolean[] nullFlags, int groupHash) throws ArenaCapacityException
    {
        if (rowCount >= maxRows)
        {
            // The buffer cannot hold more rows resident; route it through the spill seam.  The default
            // handler throws, so behaviour is unchanged.  onOverflow must not return normally (see
            // SpillHandler): if a future handler ever does, fail loudly here rather than fall through and
            // write the record, which would corrupt the window.  Every guard below follows the same rule.
            CepGuardrailMetrics.instance.arenaRowCapRejected();
            spillHandler.onOverflow(new ArenaCapacityException(
                String.format("Arena row limit exceeded: %d rows (max %d, adjust cassandra.cql.arena_aggregation.max_rows)",
                              rowCount + 1, maxRows)));
            throw new IllegalStateException("SpillHandler.onOverflow returned without diverting the row");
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
        // block cannot be placed; route it through the spill seam.  The default handler throws, so this
        // is a capacity breach as before rather than a corrupt layout.
        if (recordSize > blockSize)
        {
            CepGuardrailMetrics.instance.arenaQueryBytesRejected();
            spillHandler.onOverflow(new ArenaCapacityException(
                String.format("Arena row too large: row %d needs %d bytes but a single row must fit one %d-byte block " +
                              "(arena buffer places rows straddle-free)",
                              rowCount + 1, recordSize, blockSize)));
            throw new IllegalStateException("SpillHandler.onOverflow returned without diverting the row");
        }

        // If the record would cross the current block tail, bump it to the start of the next block.  Work
        // out the placement in a LOCAL and leave payloadUsed alone until the record is actually written, so
        // a guard that trips below does not leave payloadUsed advanced past the last stored row.
        long placement = payloadUsed;
        long offsetInBlock = placement & (blockSize - 1L);
        if (offsetInBlock + recordSize > blockSize)
            placement += (blockSize - offsetInBlock);

        // The per-query cap is the LOGICAL fill limit; hitting it names the tunable to raise.
        if (placement + recordSize > perQueryCapBytes)
        {
            CepGuardrailMetrics.instance.arenaQueryBytesRejected();
            spillHandler.onOverflow(new ArenaCapacityException(
                String.format("Query arena limit exceeded: row %d needs %d bytes but only %d remain under the per-query cap " +
                              "(adjust cassandra.cql.arena_aggregation.max_query_bytes)",
                              rowCount + 1, recordSize, perQueryCapBytes - placement)));
            throw new IllegalStateException("SpillHandler.onOverflow returned without diverting the row");
        }

        // The PHYSICAL limit is where the payload would meet the sort index growing down from the top.
        // One more row adds one 12-byte index entry, so reserve (rowCount + 1) entries.
        long indexBytes = (long) (rowCount + 1) * INDEX_ENTRY_BYTES;
        if (placement + recordSize > capacity - indexBytes)
        {
            CepGuardrailMetrics.instance.arenaRowCapRejected();
            spillHandler.onOverflow(new ArenaCapacityException(
                String.format("Arena window full: row %d needs %d bytes but the payload would meet the sort index " +
                              "(%d index bytes in a %d-byte window; adjust cassandra.cql.arena_aggregation.window_bytes " +
                              "or cassandra.cql.arena_aggregation.max_rows)",
                              rowCount + 1, recordSize, indexBytes, capacity)));
            throw new IllegalStateException("SpillHandler.onOverflow returned without diverting the row");
        }

        // All guards passed: commit the placement now.
        long recordStart = placement;
        long writePos = placement;

        for (int i = 0; i < columnCount; i++)
        {
            byte[] colBytes = rowBytes.get(i);
            boolean isNull = nullFlags[i] || colBytes == null;
            int len = isNull ? NULL_LEN : colBytes.length;

            MemorySegment lenSeg = space.slice(writePos, BYTES_PER_LENGTH_PREFIX);
            lenSeg.set(ValueLayout.JAVA_INT_UNALIGNED, 0, len);
            writePos += BYTES_PER_LENGTH_PREFIX;

            if (!isNull && len > 0)
            {
                MemorySegment dataSeg = space.slice(writePos, len);
                MemorySegment.copy(colBytes, 0, dataSeg, ValueLayout.JAVA_BYTE, 0, len);
                writePos += len;
            }
        }

        // Write the off-heap sort-index entry at the row's append position.  The pointer is the record
        // offset; the prefix comes from the comparator when one is bound, else stays zero.
        long entry = entryOffset(rowCount);
        long prefix = index != null ? index.encodePrefix(recordStart) : 0L;
        space.setLong(entry, prefix);
        space.setInt(entry + PREFIX_BYTES, (int) recordStart);

        ensureGroupHashCapacity(rowCount + 1);
        groupHashes[rowCount] = groupHash;
        payloadUsed = recordStart + recordSize;
        rowCount++;
    }

    /**
     * The logical offset of column {@code columnIndex}'s length prefix within the record at
     * {@code recordOffset}.  Walks the self-describing record from its start.
     */
    public long columnPrefixOffsetFromRecord(long recordOffset, int columnIndex)
    {
        long pos = recordOffset;
        for (int i = 0; i < columnIndex; i++)
        {
            int len = readLen(pos);
            pos += BYTES_PER_LENGTH_PREFIX + (len < 0 ? 0 : len);
        }
        return pos;
    }

    private int readLen(long pos)
    {
        return space.getInt(pos);
    }

    public boolean isNull(int row, int columnIndex)
    {
        return readLen(columnPrefixOffsetFromRecord(pointerAt(row), columnIndex)) < 0;
    }

    /**
     * The value length of the column whose length prefix sits at {@code prefixOffset}, or {@code -1}
     * if that column is null.  Reads only the prefix, allocating nothing.  Hot sort-compare path:
     * pair with {@link #columnPrefixOffsetFromRecord} and {@link #copyColumnData} to read a column in a
     * single walk of the record without slicing.
     */
    public int lengthAt(long prefixOffset)
    {
        return readLen(prefixOffset);
    }

    /**
     * Copy a column's {@code len} value bytes (the bytes after its length prefix at
     * {@code prefixOffset}) into {@code dst}, straight off the backing segment with no allocation.
     * The caller must have read {@code len} via {@link #lengthAt} and sized {@code dst} to hold it.
     */
    public void copyColumnData(long prefixOffset, int len, byte[] dst)
    {
        if (len > 0)
            space.copyTo(prefixOffset + BYTES_PER_LENGTH_PREFIX, len, dst, 0);
    }

    public MemorySegment getColumnSlice(int row, int columnIndex)
    {
        long prefix = columnPrefixOffsetFromRecord(pointerAt(row), columnIndex);
        int len = readLen(prefix);
        if (len < 0)
            return MemorySegment.NULL;

        return space.slice(prefix + BYTES_PER_LENGTH_PREFIX, len);
    }

    /**
     * Extract the record at {@code recordOffset} into a list of column byte arrays.
     */
    public List<byte[]> extractRowAt(long recordOffset)
    {
        byte[][] result = new byte[columnCount][];
        long pos = recordOffset;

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
                MemorySegment dataSeg = space.slice(pos, len);
                MemorySegment.copy(dataSeg, ValueLayout.JAVA_BYTE, 0, result[i], 0, len);
                pos += len;
            }
        }

        // Arrays.asList (not List.of) because a projected column value may be null.
        return Arrays.asList(result);
    }

    /**
     * Extract the row currently at sort position {@code position}.  Follows the off-heap pointer, so it
     * reads the row the sort placed there.
     */
    public List<byte[]> extractRow(int position)
    {
        return extractRowAt(pointerAt(position));
    }

    public int getRowCount()
    {
        return rowCount;
    }

    /**
     * The packed key prefix stored in the sort-index entry at {@code position}.  Read on the hot
     * compare path with one unaligned 8-byte load.
     */
    public long prefixAt(int position)
    {
        return space.getLong(entryOffset(position));
    }

    /**
     * The row pointer (record offset) stored in the sort-index entry at {@code position}.  The stored
     * pointer is a 4-byte value; read it unsigned so a window up to 4 GiB is addressable.
     */
    public long pointerAt(int position)
    {
        return Integer.toUnsignedLong(space.getInt(entryOffset(position) + PREFIX_BYTES));
    }

    /**
     * Swap two sort-index entries.  This swaps the full 12-byte entry (prefix and pointer) in the
     * off-heap window; the payload never moves.
     */
    public void swapIndex(int positionA, int positionB)
    {
        long a = entryOffset(positionA);
        long b = entryOffset(positionB);

        long prefixA = space.getLong(a);
        int pointerA = space.getInt(a + PREFIX_BYTES);
        long prefixB = space.getLong(b);
        int pointerB = space.getInt(b + PREFIX_BYTES);

        space.setLong(a, prefixB);
        space.setInt(a + PREFIX_BYTES, pointerB);
        space.setLong(b, prefixA);
        space.setInt(b + PREFIX_BYTES, pointerA);
    }

    /**
     * Copy the sort-index entry at {@code source} over the entry at {@code dest}.  Used by the bounded
     * top-K selection to evict the heap root when a smaller row arrives; the payload never moves.
     */
    public void copyIndex(int dest, int source)
    {
        long d = entryOffset(dest);
        long s = entryOffset(source);
        space.setLong(d, space.getLong(s));
        space.setInt(d + PREFIX_BYTES, space.getInt(s + PREFIX_BYTES));
    }

    public int getGroupHash(int row)
    {
        return groupHashes[row];
    }

    /**
     * The record offset of the row currently at sort position {@code position}.  Test-only, to assert
     * straddle-free placement (a bumped row starts on a block boundary).  Before any sort, position and
     * append order coincide, so this returns the append-order row's record offset.
     */
    public long rowLogicalOffset(int position)
    {
        return pointerAt(position);
    }
}
