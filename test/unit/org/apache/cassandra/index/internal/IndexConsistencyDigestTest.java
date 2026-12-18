/*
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
 */
package org.apache.cassandra.index.internal;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class IndexConsistencyDigestTest
{
    private static ByteBuffer bytes(String s)
    {
        return ByteBuffer.wrap(s.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void orderDoesNotMatter()
    {
        IndexConsistencyDigest a = new IndexConsistencyDigest(4);
        IndexConsistencyDigest b = new IndexConsistencyDigest(4);

        a.fold(1, bytes("reno|1"));
        a.fold(1, bytes("reno|2"));
        a.fold(2, bytes("tahoe|3"));

        // Same entries, reverse order, same buckets.
        b.fold(2, bytes("tahoe|3"));
        b.fold(1, bytes("reno|2"));
        b.fold(1, bytes("reno|1"));

        assertTrue(a.matches(b));
    }

    @Test
    public void insertThenDeleteCancels()
    {
        IndexConsistencyDigest empty = new IndexConsistencyDigest(4);
        IndexConsistencyDigest d = new IndexConsistencyDigest(4);

        // Fold an entry in, then fold the same entry out (delete uses the same call).
        d.fold(1, bytes("reno|1"));
        d.fold(1, bytes("reno|1"));

        assertTrue("insert then delete must return the bucket to empty", d.matches(empty));
    }

    @Test
    public void detectsMissingEntry()
    {
        // base-expected has three reno rows; index-actual is missing one (a stale delete no-op
        // is the opposite case, but a missing entry is the same detection).
        IndexConsistencyDigest baseExpected = new IndexConsistencyDigest(4);
        IndexConsistencyDigest indexActual = new IndexConsistencyDigest(4);

        baseExpected.fold(1, bytes("reno|1"));
        baseExpected.fold(1, bytes("reno|2"));
        baseExpected.fold(1, bytes("reno|4"));
        baseExpected.fold(2, bytes("tahoe|3"));

        indexActual.fold(1, bytes("reno|1"));
        indexActual.fold(1, bytes("reno|2"));
        // reno|4 dropped
        indexActual.fold(2, bytes("tahoe|3"));

        assertFalse(baseExpected.matches(indexActual));
        assertArrayEquals(new int[]{ 1 }, baseExpected.divergentBuckets(indexActual));
    }

    @Test
    public void detectsStaleExtraEntry()
    {
        // The delete no-op case: index-actual holds an entry the base no longer implies.
        IndexConsistencyDigest baseExpected = new IndexConsistencyDigest(4);
        IndexConsistencyDigest indexActual = new IndexConsistencyDigest(4);

        baseExpected.fold(1, bytes("reno|2"));
        baseExpected.fold(1, bytes("reno|4"));

        indexActual.fold(1, bytes("reno|1")); // stale: id 1 was deleted from the base
        indexActual.fold(1, bytes("reno|2"));
        indexActual.fold(1, bytes("reno|4"));

        assertFalse(baseExpected.matches(indexActual));
        assertArrayEquals(new int[]{ 1 }, baseExpected.divergentBuckets(indexActual));
    }

    @Test
    public void mergeEqualsSequentialFolds()
    {
        IndexConsistencyDigest whole = new IndexConsistencyDigest(4);
        whole.fold(0, bytes("reno|1"));
        whole.fold(1, bytes("reno|2"));
        whole.fold(3, bytes("tahoe|3"));

        // Two "SSTables", each with part of the data, merged.
        IndexConsistencyDigest s1 = new IndexConsistencyDigest(4);
        s1.fold(0, bytes("reno|1"));
        s1.fold(1, bytes("reno|2"));

        IndexConsistencyDigest s2 = new IndexConsistencyDigest(4);
        s2.fold(3, bytes("tahoe|3"));

        s1.merge(s2);
        assertTrue(whole.matches(s1));
    }
}
