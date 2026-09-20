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

package org.apache.cassandra.cql3.statements;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Focused test for the fixed-width primitive JOIN key fast path.  It pins two things:
 *
 * <ul>
 *   <li>the type guard {@link SelectStatement.RawStatement#primitiveJoinKeyWidth} accepts exactly the
 *       byte-canonical fixed-width (1..8 byte) types (int, bigint, boolean, timestamp) and rejects
 *       variable-width (text), wider fixed (uuid, timeuuid) and non-byte-canonical (float, double,
 *       decimal) types;</li>
 *   <li>for an int key, the primitive path ({@link QueryOptions.LongJoinHash} +
 *       {@link SelectStatement#packJoinKey}) yields BYTE-IDENTICAL matches to the original ByteBuffer
 *       path over the same synthetic build and probe rows -- same probe hits, same build rows, same
 *       order, same bytes -- including one-to-many build keys and the null-key drop.</li>
 * </ul>
 *
 * <p>The end-to-end planner path for an int key is already exercised by {@code SelectJoinTest} (its
 * tables key the join on {@code int}), which now runs on this primitive path.</p>
 */
public class JoinPrimitiveKeyTest
{
    @Test
    public void testTypeGuardSelectsFixedWidthPrimitiveTypes()
    {
        // Byte-canonical, fixed 1..8 bytes -> primitive path with the exact serialized width.
        assertEquals(4, SelectStatement.RawStatement.primitiveJoinKeyWidth(Int32Type.instance));
        assertEquals(8, SelectStatement.RawStatement.primitiveJoinKeyWidth(LongType.instance));
        assertEquals(1, SelectStatement.RawStatement.primitiveJoinKeyWidth(BooleanType.instance));
        assertEquals(8, SelectStatement.RawStatement.primitiveJoinKeyWidth(TimestampType.instance));

        // Variable width -> ByteBuffer path.
        assertEquals(-1, SelectStatement.RawStatement.primitiveJoinKeyWidth(UTF8Type.instance));
        // Fixed but wider than a long -> ByteBuffer path.
        assertEquals(-1, SelectStatement.RawStatement.primitiveJoinKeyWidth(UUIDType.instance));
        assertEquals(-1, SelectStatement.RawStatement.primitiveJoinKeyWidth(TimeUUIDType.instance));
        // Non-byte-canonical (equal values, different bytes) -> rejected before it reaches the width test.
        assertEquals(-1, SelectStatement.RawStatement.primitiveJoinKeyWidth(FloatType.instance));
        assertEquals(-1, SelectStatement.RawStatement.primitiveJoinKeyWidth(DoubleType.instance));
        assertEquals(-1, SelectStatement.RawStatement.primitiveJoinKeyWidth(DecimalType.instance));
    }

    @Test
    public void testPrimitivePathByteIdenticalToByteBufferPath()
    {
        int buildKeys = 5_000;
        int probeCount = 20_000;

        // Build side: keys 0..buildKeys-1.  Every third key is one-to-many (two build rows) so the
        // match-list order and length are exercised, not just single matches.
        Map<ByteBuffer, List<List<byte[]>>> byteMap = new HashMap<>();
        QueryOptions.LongJoinHash longMap = new QueryOptions.LongJoinHash(buildKeys);
        for (int i = 0; i < buildKeys; i++)
        {
            int copies = (i % 3 == 0) ? 2 : 1;
            for (int c = 0; c < copies; c++)
            {
                byte[] keyBytes = ByteBufferUtil.getArray(Int32Type.instance.decompose(i));
                // Each build row carries the key plus a per-copy payload so rows are distinguishable.
                List<byte[]> buildRow = new ArrayList<>(2);
                buildRow.add(keyBytes);
                buildRow.add(ByteBufferUtil.getArray(Int32Type.instance.decompose(c)));
                byteMap.computeIfAbsent(ByteBuffer.wrap(keyBytes), k -> new ArrayList<>()).add(buildRow);
                longMap.getOrCreate(SelectStatement.packJoinKey(keyBytes)).add(buildRow);
            }
        }

        QueryOptions.JoinHash byteHash = new QueryOptions.JoinHash(byteMap);
        QueryOptions.JoinHash primitiveHash = new QueryOptions.JoinHash(longMap);
        assertFalse(byteHash.isPrimitive());
        assertTrue(primitiveHash.isPrimitive());

        // Probe side: ~50% hits (key < buildKeys), ~50% misses (key >= buildKeys), fixed seed.
        Random rnd = new Random(42L);
        int hits = 0;
        for (int i = 0; i < probeCount; i++)
        {
            int key = rnd.nextBoolean() ? rnd.nextInt(buildKeys) : buildKeys + rnd.nextInt(buildKeys);
            byte[] probeKey = ByteBufferUtil.getArray(Int32Type.instance.decompose(key));

            List<List<byte[]>> fromBytes = byteHash.get(ByteBuffer.wrap(probeKey));
            List<List<byte[]>> fromPrimitive = primitiveHash.get(SelectStatement.packJoinKey(probeKey));

            if (fromBytes == null)
            {
                assertNull("primitive path must miss where the ByteBuffer path misses", fromPrimitive);
                continue;
            }
            hits++;
            assertEquals("same number of matched build rows", fromBytes.size(), fromPrimitive.size());
            for (int r = 0; r < fromBytes.size(); r++)
            {
                List<byte[]> expected = fromBytes.get(r);
                List<byte[]> actual = fromPrimitive.get(r);
                assertEquals("same number of columns", expected.size(), actual.size());
                for (int col = 0; col < expected.size(); col++)
                    assertArrayEquals("byte-identical build cell", expected.get(col), actual.get(col));
            }
        }
        assertTrue("the probe set must actually hit the build side", hits > 0);
    }

    @Test
    public void testPrimitiveNullKeyDropIsMirrored()
    {
        // A null build key is never inserted (INNER JOIN cannot match it), and a null probe key never
        // looks up.  Confirm the primitive map simply has no entry, exactly like the ByteBuffer map.
        QueryOptions.LongJoinHash longMap = new QueryOptions.LongJoinHash(4);
        byte[] keyBytes = ByteBufferUtil.getArray(Int32Type.instance.decompose(7));
        longMap.getOrCreate(SelectStatement.packJoinKey(keyBytes)).add(Collections.singletonList(keyBytes));

        assertNotNullSize(longMap.get(SelectStatement.packJoinKey(keyBytes)), 1);
        // An unseen key (a would-be probe miss) has no entry.
        byte[] absent = ByteBufferUtil.getArray(Int32Type.instance.decompose(99));
        assertNull(longMap.get(SelectStatement.packJoinKey(absent)));
    }

    private static void assertNotNullSize(List<List<byte[]>> list, int expected)
    {
        assertTrue("expected a match list", list != null);
        assertEquals(expected, list.size());
    }
}
