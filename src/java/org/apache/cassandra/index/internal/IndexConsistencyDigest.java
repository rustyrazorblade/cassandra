/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.index.internal;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.utils.MurmurHash;

/**
 * An order-independent 128-bit digest per token-range bucket for a legacy
 * secondary index.
 *
 * Each index entry contributes a 128-bit hash of its canonical bytes.  The
 * contributions combine by XOR, which gives three properties the design needs:
 *
 *  - Order does not matter.  XOR is commutative and associative, so entries can
 *    arrive in any order and across any number of SSTables.
 *  - Insert and delete cancel.  XOR is self-inverse, so folding an entry in and
 *    later folding the same entry out returns the bucket to its prior value.
 *  - SSTables merge cheaply.  Two SSTables' digests combine by XOR of matching
 *    buckets, which is what compaction needs.
 *
 * The index-actual side and the base-expected side both hash the SAME canonical
 * tuple (indexed value, base partition key, base clustering).  So two buckets are
 * equal exactly when the index matches the base for that token range.
 *
 * A collision (two different bucket contents hashing equal) is possible but
 * negligible with 128 bits, and never returns wrong data to a client: the read
 * path still re-reads the base row and filters stale hits.  A missed divergence
 * only delays a scheduled rebuild.
 *
 * This class is not thread-safe.  Callers hold one instance per SSTable writer or
 * per verify pass.
 */
public class IndexConsistencyDigest
{
    private final int numBuckets;
    // Two parallel arrays hold the 128-bit accumulator for each bucket.
    private final long[] hi;
    private final long[] lo;
    // Reused hash output.  fold() runs serially and copies the two words out at once, so a single
    // array is safe and avoids a per-row allocation.
    private final long[] hashScratch = new long[2];

    public IndexConsistencyDigest(int numBuckets)
    {
        if (numBuckets <= 0)
            throw new IllegalArgumentException("numBuckets must be positive");
        this.numBuckets = numBuckets;
        this.hi = new long[numBuckets];
        this.lo = new long[numBuckets];
    }

    public int numBuckets()
    {
        return numBuckets;
    }

    /**
     * Fold one entry's canonical bytes into the given bucket.  Used for both
     * insert and delete: XOR is self-inverse, so the same call reverses a prior
     * one.
     */
    public void fold(int bucket, ByteBuffer canonicalBytes)
    {
        MurmurHash.hash3_x64_128(canonicalBytes, canonicalBytes.position(), canonicalBytes.remaining(), 0, hashScratch);
        hi[bucket] ^= hashScratch[0];
        lo[bucket] ^= hashScratch[1];
    }

    /** Combine another digest of the same width into this one, bucket by bucket. */
    public void merge(IndexConsistencyDigest other)
    {
        if (other.numBuckets != numBuckets)
            throw new IllegalArgumentException("bucket count mismatch: " + numBuckets + " vs " + other.numBuckets);
        for (int i = 0; i < numBuckets; i++)
        {
            hi[i] ^= other.hi[i];
            lo[i] ^= other.lo[i];
        }
    }

    /** Return the buckets whose 128-bit value differs from the other digest. */
    public int[] divergentBuckets(IndexConsistencyDigest other)
    {
        if (other.numBuckets != numBuckets)
            throw new IllegalArgumentException("bucket count mismatch: " + numBuckets + " vs " + other.numBuckets);
        List<Integer> diff = new ArrayList<>();
        for (int i = 0; i < numBuckets; i++)
        {
            if (hi[i] != other.hi[i] || lo[i] != other.lo[i])
                diff.add(i);
        }
        int[] out = new int[diff.size()];
        for (int i = 0; i < out.length; i++)
            out[i] = diff.get(i);
        return out;
    }

    /** True when every bucket matches the other digest. */
    public boolean matches(IndexConsistencyDigest other)
    {
        return divergentBuckets(other).length == 0;
    }

    public long bucketHi(int bucket)
    {
        return hi[bucket];
    }

    public long bucketLo(int bucket)
    {
        return lo[bucket];
    }
}
