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

import java.util.Arrays;
import java.util.List;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * Compares two rows by key columns using their order-preserving {@link ByteComparable} encoding.
 *
 * <p>This class owns the arena sort-index layout in ONE place.  Each row gets a normalized sort key:
 * a single byte string whose plain unsigned byte comparison reproduces Cassandra's multi-column
 * {@link AbstractType#compare} order exactly, including null-first ordering and per-column reversal.
 * The key is built with {@link ByteSource#withTerminator}, the same multi-component machinery a
 * clustering/composite key uses, so parity with the typed comparator holds by construction rather
 * than by a hand-rolled encoding.  Reversal inverts the value bytes of a component (exactly as
 * {@code ReversedType} does); null-first ordering comes free from the {@code NEXT_COMPONENT_NULL}
 * marker sorting below {@code NEXT_COMPONENT}.
 *
 * <p>The sort index inlines a fixed-width PREFIX of that key packed into a single unsigned
 * {@code long}.  A compare first resolves the two prefixes with one 64-bit unsigned compare; only on
 * a prefix tie does it fall back to the full key, compared unsigned byte-by-byte (never
 * {@link AbstractType#compare}).  Default prefix width is 8 bytes (Graefe's sweet spot), tunable via
 * {@code cassandra.cql.arena_aggregation.sort_prefix_bytes}.
 *
 * <p>The index entry is {@code prefix + row-pointer}, held OFF-HEAP in the query window and owned
 * physically by {@link ArenaRowBuffer} (its 12-byte width and placement).  This class owns the VALUE
 * of the packed prefix (the encoding) and the compare.  {@link #encodePrefix} builds the packed prefix
 * for a record at append time; {@link #compare} reads the two prefixes the buffer stored and, only on
 * a prefix tie, recomputes and compares the full normalized keys straight from the records.
 *
 * <p>The compare path does not cache keys: a prefix tie is rare with an 8-byte prefix, so the tie-break
 * recomputes the two keys from their records rather than holding an on-heap cache.  This keeps the sort
 * state fully off-heap; the comparator holds only the immutable key-column metadata.
 */
public final class ArenaRowComparator
{
    // The byte-comparable version the storage engine and BTI trie use.
    private static final ByteComparable.Version VERSION = ByteComparable.Version.OSS50;

    // A long holds at most 8 bytes, so a wider prefix cannot be packed; clamp to that.
    private static final int MAX_PREFIX_BYTES = 8;

    private final ArenaRowBuffer buffer;

    // Sort-key metadata held as primitive arrays (types stay objects) so the hot loop indexes flat
    // arrays instead of walking boxed Lists.  Converted once; count/order semantics are identical to
    // the incoming Lists.
    private final int[] keyColumnIndices;
    private final AbstractType<?>[] keyColumnTypes;
    private final boolean[] keyColumnReversed;

    // Inlined-prefix width, in bytes, clamped to [1, 8].  Owned here so the encoding lives in one place.
    private final int prefixBytes;

    public ArenaRowComparator(ArenaRowBuffer buffer,
                              List<Integer> keyColumnIndices,
                              List<AbstractType<?>> keyColumnTypes,
                              List<Boolean> keyColumnReversed)
    {
        this.buffer = buffer;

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

        int configured = CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_SORT_PREFIX_BYTES.getInt();
        this.prefixBytes = Math.max(1, Math.min(MAX_PREFIX_BYTES, configured));
    }

    /**
     * Compare the rows at two sort positions by their key columns.  Reads the packed prefix the buffer
     * stored in each off-heap index entry and resolves it with one unsigned long compare; only a prefix
     * tie recomputes and compares the full normalized keys from the records.
     *
     * @param positionA first sort position
     * @param positionB second sort position
     * @return comparison result following the standard Comparator contract
     */
    public int compare(int positionA, int positionB)
    {
        int cmp = Long.compareUnsigned(buffer.prefixAt(positionA), buffer.prefixAt(positionB));
        if (cmp != 0)
            return cmp;

        // Prefix tie: recompute both whole keys from their records and compare unsigned.
        // Arrays.compareUnsigned treats a shorter key that is a prefix of the other as smaller, which
        // is the byte-comparable ordering.
        byte[] keyA = encodeKeyAt(buffer.pointerAt(positionA));
        byte[] keyB = encodeKeyAt(buffer.pointerAt(positionB));
        return Arrays.compareUnsigned(keyA, keyB);
    }

    /**
     * Encode the packed key prefix for the record at {@code recordOffset}.  Called by
     * {@link ArenaRowBuffer#appendRow} to fill the off-heap index entry's prefix slot.
     */
    public long encodePrefix(long recordOffset)
    {
        return packPrefix(encodeKeyAt(recordOffset));
    }

    /**
     * Encode the whole sort key of the record at {@code recordOffset} into one order-preserving byte
     * string.  Each key column becomes a component: null columns contribute a null source (the combiner
     * emits {@code NEXT_COMPONENT_NULL}, which sorts first regardless of direction); a reversed column
     * has its value bytes inverted, the same transform {@code ReversedType} applies.
     * {@link ByteSource#withTerminator} joins the components prefix-free, so the concatenation compares
     * like the multi-column typed comparator.
     */
    private byte[] encodeKeyAt(long recordOffset)
    {
        ByteSource[] components = new ByteSource[keyColumnIndices.length];
        for (int i = 0; i < keyColumnIndices.length; i++)
        {
            long prefixOffset = buffer.columnPrefixOffsetFromRecord(recordOffset, keyColumnIndices[i]);
            int len = buffer.lengthAt(prefixOffset);

            if (len < 0)
            {
                components[i] = null; // null column -> null-first via NEXT_COMPONENT_NULL
                continue;
            }

            // Fresh per-column array: withTerminator reads the components lazily when the key is
            // drained below, so each source must own its bytes for the lifetime of the drain.  This
            // runs once per row at append (for the prefix) and again only on a rare prefix tie.
            byte[] value = new byte[len];
            buffer.copyColumnData(prefixOffset, len, value);

            ByteSource source = keyColumnTypes[i].asComparableBytes(ByteArrayAccessor.instance, value, VERSION);
            if (source == null)
            {
                // The type maps this value (e.g. an empty numeric) to no byte-comparable, i.e. treats
                // it as null for ordering; combine it as a null component.
                components[i] = null;
                continue;
            }

            components[i] = keyColumnReversed[i] ? invert(source) : source;
        }

        ByteSource combined = ByteSource.withTerminator(ByteSource.TERMINATOR, components);
        return ByteSourceInverse.readBytes(combined, 32);
    }

    /**
     * Invert every byte of a source (XOR 0xFF), the transform {@code ReversedType} uses to turn an
     * ascending byte-comparable into a descending one while staying weakly prefix-free.
     */
    private static ByteSource invert(ByteSource source)
    {
        return () ->
        {
            int v = source.next();
            return v == ByteSource.END_OF_STREAM ? v : v ^ 0xFF;
        };
    }

    /**
     * Pack the first {@code prefixBytes} of the key into an unsigned long, most-significant byte
     * first, left-aligned and zero-padded.  Padding with 0x00 is safe because a prefix tie always
     * falls back to the full key: two keys with equal packed prefixes are equal over those bytes, and
     * any packed-prefix difference reflects a genuine unsigned difference within the prefix.
     */
    private long packPrefix(byte[] key)
    {
        long p = 0;
        for (int i = 0; i < prefixBytes; i++)
        {
            p <<= 8;
            if (i < key.length)
                p |= (key[i] & 0xFFL);
        }
        // Left-align when the prefix is narrower than a full long so unsigned-long order matches the
        // unsigned byte order of the leading bytes.
        p <<= 8 * (MAX_PREFIX_BYTES - prefixBytes);
        return p;
    }
}
