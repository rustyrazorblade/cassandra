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

import org.apache.cassandra.cql3.JoinHashTable;

/**
 * Off-heap radix-partitioned hash table for the broadcast JOIN build side.
 *
 * <p>The build side is materialized off-heap in a scratch window, laid out as:
 * <ul>
 *   <li>BUILD RECORDS grow UP from offset 0, in the exact {@link ArenaRowBuffer} format: per column
 *       a 4-byte length prefix then data bytes, {@code -1} for null, {@code 0} for empty.  The join
 *       key is column {@code buildKeyIndex} inside each record.</li>
 *   <li>The HASH DIRECTORY and per-partition BUCKET ARRAYS grow DOWN from the top.  The directory
 *       sits at the very top: {@code P} slots, each holding a partition's bucket-array offset and its
 *       bucket count.  Below the directory sit the {@code P} bucket arrays.</li>
 * </ul>
 * A bucket entry is 12 bytes: an 8-byte TAG (primitive: {@code packJoinKey} value; general: fmix64
 * hash of key bytes) and a 4-byte RECORD POINTER stored ONE-BASED (0 = empty slot).  The one-based
 * pointer makes 0 an unambiguous empty-slot sentinel, so a fresh or reused window (zeroed on release)
 * reads all buckets as empty.
 *
 * <p>Partition by the low bits of the tag: {@code partition = hash & (P - 1)}.  Within a partition,
 * open-addressing linear probe from the tag's slot to the first empty slot.  Repeated keys cluster;
 * a probe scans from the slot collecting every entry whose tag (and, on the general path, full key
 * bytes) matches, until an empty slot.
 *
 * <p>The build is a single-pass fill over the already-materialized build {@code ResultSet}: walk once,
 * hashing each non-null key, writing records and inserting bucket entries.  (A histogram + scatter
 * optimization is deferred.)</p>
 *
 * <p>Probe: compute the tag, partition, and scan the partition's bucket array collecting matches.  On
 * the general path, confirm each with a full byte compare of the probe key against the build record's
 * key column.  Return the list of matching build rows.</p>
 */
public final class ArenaJoinHash implements JoinHashTable, AutoCloseable
{
    private static final int BYTES_PER_LENGTH_PREFIX = 4;
    private static final int NULL_LEN = -1;
    // Bucket entry: 8-byte TAG + 4-byte record pointer (one-based).
    private static final int TAG_BYTES = Long.BYTES;
    private static final int POINTER_BYTES = Integer.BYTES;
    private static final int BUCKET_ENTRY_BYTES = TAG_BYTES + POINTER_BYTES;
    // Directory entry: 8-byte bucket-array offset + 4-byte bucket count.
    private static final int DIR_OFFSET_BYTES = Long.BYTES;
    private static final int DIR_COUNT_BYTES = Integer.BYTES;
    private static final int DIR_ENTRY_BYTES = DIR_OFFSET_BYTES + DIR_COUNT_BYTES;

    private final ArenaScratchPool.QueryScratch queryScratch;
    private final ArenaScratchPool.ScratchSpace space;
    private final int buildKeyIndex;
    private final int columnCount;
    private final boolean primitiveKey;
    private final int partitions;
    private final int partitionMask;

    /**
     * Build the off-heap hash from an already-materialized build {@code ResultSet}.
     *
     * @param buildRows        the fully materialized build rows
     * @param buildKeyIndex    the column index of the join key in each build row
     * @param columnCount      the number of columns in each build row
     * @param primitiveKeyWidth serialized width when the key is a fixed-width primitive type, else -1
     * @param maxQueryBytes    the per-query scratch cap
     * @param deadlineNanos    the query deadline on the {@code MonotonicClock.Global.preciseTime} timeline
     * @throws ArenaCapacityException if the build overflows the window
     */
    public static ArenaJoinHash build(List<List<byte[]>> buildRows,
                                      int buildKeyIndex,
                                      int columnCount,
                                      int primitiveKeyWidth,
                                      long maxQueryBytes,
                                      long deadlineNanos) throws ArenaCapacityException
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        ArenaScratchPool.QueryScratch qs = pool.acquire(maxQueryBytes, deadlineNanos);
        try
        {
            ArenaJoinHash hash = new ArenaJoinHash(qs, buildKeyIndex, columnCount, primitiveKeyWidth);
            hash.fillBuild(buildRows);
            return hash;
        }
        catch (Exception e)
        {
            qs.close();
            throw e;
        }
    }

    private ArenaJoinHash(ArenaScratchPool.QueryScratch queryScratch,
                          int buildKeyIndex,
                          int columnCount,
                          int primitiveKeyWidth)
    {
        this.queryScratch = queryScratch;
        this.space = queryScratch.space();
        this.buildKeyIndex = buildKeyIndex;
        this.columnCount = columnCount;
        this.primitiveKey = primitiveKeyWidth > 0;

        // A bucket entry stores the record offset as a ONE-BASED signed int (0 = empty slot).  The
        // largest stored value is recordOffset + 1, and a record offset is always below the window
        // capacity.  If the window is 2 GiB or larger, that value overflows a signed int and the probe
        // reads a corrupt pointer.  Reject such a window up front rather than corrupt silently.
        if (queryScratch.space().capacity() > Integer.MAX_VALUE - 1)
            throw new IllegalStateException(
                "Arena JOIN window too large for a one-based 31-bit record pointer: "
                + queryScratch.space().capacity() + " bytes (max " + (Integer.MAX_VALUE - 1) + ')');

        // Derive partition count from window size, targeting 512 KiB per partition (L2-resident),
        // clamped to [64, 1024].  This keeps a partition + its bucket array L2-resident.
        long windowBytes = space.capacity();
        int p = 64;
        while (p < 1024 && windowBytes / (p * 2) >= 512 * 1024)
            p *= 2;
        this.partitions = p;
        this.partitionMask = p - 1;
    }

    /**
     * Single-pass build: walk the build rows once, hash each non-null key, write its record,
     * and insert its bucket entry.
     */
    private void fillBuild(List<List<byte[]>> buildRows) throws ArenaCapacityException
    {
        long capacity = space.capacity();
        // Reserve the directory at the very top: P entries, each (8-byte offset + 4-byte count).
        long dirStart = capacity - (long) partitions * DIR_ENTRY_BYTES;

        // Count rows per partition in a single pass.
        int[] partitionCounts = new int[partitions];
        for (List<byte[]> row : buildRows)
        {
            byte[] keyBytes = row.get(buildKeyIndex);
            if (keyBytes == null)
                continue; // null join key is dropped (INNER JOIN)
            long tag = computeTag(keyBytes);
            int p = (int) (tag & partitionMask);
            partitionCounts[p]++;
        }

        // Allocate bucket arrays: prefix-sum the counts into offsets.  Bucket arrays grow down
        // from below the directory.  Each partition gets (count * 1.5) buckets to keep load < 0.67.
        long bucketTop = dirStart;
        long[] partitionBucketStart = new long[partitions];
        int[] partitionBucketCapacity = new int[partitions];
        for (int p = 0; p < partitions; p++)
        {
            int count = partitionCounts[p];
            int bucketCapacity = Math.max(4, count + count / 2); // 1.5x for load < 0.67
            long bucketBytes = (long) bucketCapacity * BUCKET_ENTRY_BYTES;
            bucketTop -= bucketBytes;
            partitionBucketStart[p] = bucketTop;
            partitionBucketCapacity[p] = bucketCapacity;
            // Write the directory entry: offset + count.
            long dirEntry = dirStart + (long) p * DIR_ENTRY_BYTES;
            space.setLong(dirEntry, bucketTop);
            space.setInt(dirEntry + DIR_OFFSET_BYTES, bucketCapacity);
        }

        long payloadUsed = 0;
        int[] partitionFill = new int[partitions];

        // Scatter pass: walk build rows, write records and insert bucket entries.
        for (List<byte[]> row : buildRows)
        {
            byte[] keyBytes = row.get(buildKeyIndex);
            if (keyBytes == null)
                continue;

            // Compute record size.
            long recordSize = 0;
            for (int i = 0; i < columnCount; i++)
            {
                recordSize += BYTES_PER_LENGTH_PREFIX;
                byte[] colBytes = row.get(i);
                if (colBytes != null)
                    recordSize += colBytes.length;
            }

            // Check bounds: record must fit before the bucket region.
            if (payloadUsed + recordSize > bucketTop)
            {
                throw new ArenaCapacityException(
                    String.format("Arena JOIN build overflow: record needs %d bytes but only %d remain",
                                  recordSize, bucketTop - payloadUsed));
            }

            // Write the record.
            long recordOffset = payloadUsed;
            long writePos = recordOffset;
            for (int i = 0; i < columnCount; i++)
            {
                byte[] colBytes = row.get(i);
                int len = (colBytes == null) ? NULL_LEN : colBytes.length;
                space.slice(writePos, BYTES_PER_LENGTH_PREFIX).set(java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED, 0, len);
                writePos += BYTES_PER_LENGTH_PREFIX;
                if (len > 0)
                {
                    java.lang.foreign.MemorySegment dataSeg = space.slice(writePos, len);
                    java.lang.foreign.MemorySegment.copy(colBytes, 0, dataSeg, java.lang.foreign.ValueLayout.JAVA_BYTE, 0, len);
                    writePos += len;
                }
            }
            payloadUsed = writePos;

            // Insert into the partition's bucket array (open addressing).
            long tag = computeTag(keyBytes);
            int p = (int) (tag & partitionMask);
            long bucketArrayStart = partitionBucketStart[p];
            int bucketCap = partitionBucketCapacity[p];
            int slot = (int) ((tag >>> Integer.numberOfTrailingZeros(partitions)) % bucketCap);

            // Linear probe to first empty slot (pointer == 0).
            boolean inserted = false;
            for (int probe = 0; probe < bucketCap; probe++)
            {
                int idx = (slot + probe) % bucketCap;
                long entryOffset = bucketArrayStart + (long) idx * BUCKET_ENTRY_BYTES;
                int ptr = space.getInt(entryOffset + TAG_BYTES);
                if (ptr == 0)
                {
                    // Empty slot: insert tag + one-based pointer.
                    space.setLong(entryOffset, tag);
                    space.setInt(entryOffset + TAG_BYTES, (int) recordOffset + 1);
                    partitionFill[p]++;
                    inserted = true;
                    break;
                }
            }
            if (!inserted)
            {
                throw new ArenaCapacityException(
                    String.format("Arena JOIN bucket overflow in partition %d (capacity %d)", p, bucketCap));
            }
        }
    }

    /**
     * Compute the 64-bit tag for a join key.  Primitive path: {@code packJoinKey}.  General path:
     * fmix64 avalanche hash of the key bytes.
     */
    private long computeTag(byte[] keyBytes)
    {
        if (primitiveKey)
            return JoinHashTable.packJoinKey(keyBytes);
        else
            return fmix64(Arrays.hashCode(keyBytes));
    }

    /**
     * fmix64 avalanche finalizer from MurmurHash3.  Takes a cheap {@code Arrays.hashCode} and
     * avalanches it into a uniform 64-bit tag.  Do NOT use {@code Murmur3Partitioner}: that hashes
     * the raw bytes and we need a tag of the already-serialized key.
     */
    private static long fmix64(long k)
    {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }

    /**
     * Build side: not used by the arena path.  The build loop writes records directly via
     * {@link #fillBuild}.  This method exists only for the {@link JoinHashTable} seam.
     */
    @Override
    public List<List<byte[]>> getOrCreate(byte[] keyBytes)
    {
        throw new UnsupportedOperationException("ArenaJoinHash build uses fillBuild, not getOrCreate");
    }

    /**
     * Probe side: return the build rows that carry {@code keyBytes}, or null when none.
     */
    @Override
    public List<List<byte[]>> get(byte[] keyBytes)
    {
        if (keyBytes == null)
            return null;

        long tag = computeTag(keyBytes);
        int p = (int) (tag & partitionMask);

        // Read the partition's directory entry.
        long capacity = space.capacity();
        long dirStart = capacity - (long) partitions * DIR_ENTRY_BYTES;
        long dirEntry = dirStart + (long) p * DIR_ENTRY_BYTES;
        long bucketArrayStart = space.getLong(dirEntry);
        int bucketCap = space.getInt(dirEntry + DIR_OFFSET_BYTES);

        int slot = (int) ((tag >>> Integer.numberOfTrailingZeros(partitions)) % bucketCap);

        List<List<byte[]>> matches = null;

        // Linear probe: scan from slot until an empty slot (pointer == 0).
        for (int probe = 0; probe < bucketCap; probe++)
        {
            int idx = (slot + probe) % bucketCap;
            long entryOffset = bucketArrayStart + (long) idx * BUCKET_ENTRY_BYTES;
            long entryTag = space.getLong(entryOffset);
            int ptr = space.getInt(entryOffset + TAG_BYTES);

            if (ptr == 0)
                break; // empty slot: no more matches

            if (entryTag == tag)
            {
                // Tag matches.  On the general path, confirm with a full byte compare.
                long recordOffset = ptr - 1; // convert from one-based
                if (primitiveKey || keysEqual(recordOffset, keyBytes))
                {
                    if (matches == null)
                        matches = new ArrayList<>();
                    matches.add(extractRowAt(recordOffset));
                }
            }
        }

        return matches;
    }

    /**
     * Compare the probe key {@code keyBytes} against the build record's key column at
     * {@code recordOffset}.  Used on the general path to confirm a tag match.
     */
    private boolean keysEqual(long recordOffset, byte[] keyBytes)
    {
        // Walk to the key column in the record.
        long pos = recordOffset;
        for (int i = 0; i < buildKeyIndex; i++)
        {
            int len = space.getInt(pos);
            pos += BYTES_PER_LENGTH_PREFIX + (len < 0 ? 0 : len);
        }

        // Read the key column's length prefix.
        int buildKeyLen = space.getInt(pos);
        if (buildKeyLen != keyBytes.length)
            return false;

        pos += BYTES_PER_LENGTH_PREFIX;

        // Compare the key bytes.
        for (int i = 0; i < buildKeyLen; i++)
        {
            byte buildByte = space.slice(pos + i, 1).get(java.lang.foreign.ValueLayout.JAVA_BYTE, 0);
            if (buildByte != keyBytes[i])
                return false;
        }
        return true;
    }

    /**
     * Extract the record at {@code recordOffset} into a list of column byte arrays, matching
     * {@link ArenaRowBuffer#extractRowAt}.
     */
    private List<byte[]> extractRowAt(long recordOffset)
    {
        byte[][] result = new byte[columnCount][];
        long pos = recordOffset;

        for (int i = 0; i < columnCount; i++)
        {
            int len = space.getInt(pos);
            pos += BYTES_PER_LENGTH_PREFIX;

            if (len < 0)
            {
                result[i] = null;
            }
            else if (len == 0)
            {
                result[i] = new byte[0];
            }
            else
            {
                result[i] = new byte[len];
                java.lang.foreign.MemorySegment dataSeg = space.slice(pos, len);
                java.lang.foreign.MemorySegment.copy(dataSeg, java.lang.foreign.ValueLayout.JAVA_BYTE, 0, result[i], 0, len);
                pos += len;
            }
        }

        return Arrays.asList(result);
    }

    @Override
    public void close()
    {
        queryScratch.close();
    }
}
