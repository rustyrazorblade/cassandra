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
package org.apache.cassandra.cql3;

import java.util.List;

/**
 * The build side of a broadcast hash JOIN, keyed on the raw serialized join-key bytes.
 *
 * <p>This seam hides how the build rows are stored.  {@link QueryOptions.JoinHash} is the on-heap
 * implementation: a {@code HashMap<ByteBuffer, ...>} for a general key, or a primitive long-keyed map
 * for a fixed-width key.  A later implementation stores the same rows in an off-heap arena.  The build
 * loop and the probe loop in {@code SelectStatement} both work through this interface, so neither knows
 * which storage backs the hash.  Research POC (CQL_JOIN_ENABLED).</p>
 *
 * <p>The caller never passes a null key.  An INNER JOIN drops a null join key before it reaches the
 * hash, on both the build side and the probe side.</p>
 */
public interface JoinHashTable
{
    /**
     * Build side.  Returns the row list stored for {@code keyBytes}, creating and inserting an empty
     * list when the key is absent.  The caller adds the build row to the returned list.
     *
     * @param keyBytes the raw serialized join key; never null.
     */
    List<List<byte[]>> getOrCreate(byte[] keyBytes);

    /**
     * Probe side.  Returns the build rows that carry {@code keyBytes}, or null when the build side has
     * none.
     *
     * @param keyBytes the raw serialized join key; never null.
     */
    List<List<byte[]>> get(byte[] keyBytes);

    /**
     * Packs the raw serialized bytes of a fixed-width (&lt;= 8 bytes) join key into a long, big-endian.
     * All values of a given fixed-width type share the same length, so this is a collision-free
     * bijection: two keys pack to the same long only when their bytes are equal.  A fixed-width key uses
     * this to avoid the per-probe {@code ByteBuffer.wrap} allocation and the byte-walk content hash.
     */
    static long packJoinKey(byte[] keyBytes)
    {
        long v = 0;
        for (byte b : keyBytes)
            v = (v << 8) | (b & 0xFFL);
        return v;
    }
}
