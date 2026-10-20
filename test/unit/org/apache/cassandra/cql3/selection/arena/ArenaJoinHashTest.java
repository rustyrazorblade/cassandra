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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.MonotonicClock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Builds an {@link ArenaJoinHash} directly from rows, with no CQL, and checks every probe against a
 * plain on-heap map of the same rows.
 */
public class ArenaJoinHashTest
{
    private static final long WINDOW = 4L * 1024 * 1024;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(2);
    }

    @Test
    public void fixedWidthKeyProbeReturnsEveryBuildRowWithThatKey() throws Exception
    {
        // Key column 1 is an int with duplicates; column 0 is a payload; column 2 is null on some rows.
        List<List<byte[]>> rows = new ArrayList<>();
        for (int i = 0; i < 3000; i++)
            rows.add(Arrays.asList(text("row" + i), intKey(i % 100), i % 7 == 0 ? null : text("v" + i)));

        try (ArenaJoinHash hash = ArenaJoinHash.build(rows, 1, 3, Integer.BYTES, WINDOW, deadline()))
        {
            for (int k = 0; k < 100; k++)
                assertThat(render(hash.get(intKey(k)))).containsExactlyInAnyOrderElementsOf(render(expected(rows, 1, intKey(k))));
            assertThat(hash.get(intKey(100))).isNull();
            assertThat(hash.get(intKey(-1))).isNull();
        }
        assertThat(ArenaScratchPool.getInstance().getStats().committedBytes).isZero();
    }

    @Test
    public void variableWidthKeyProbeReturnsEveryBuildRowWithThatKey() throws Exception
    {
        // Text keys of different lengths, a shared prefix, and an empty key.
        List<String> keys = List.of("", "a", "ab", "abc", "b", "abcdefghijklmnopqrstuvwxyz");
        List<List<byte[]>> rows = new ArrayList<>();
        for (int i = 0; i < 600; i++)
            rows.add(Arrays.asList(text(keys.get(i % keys.size())), intKey(i)));

        try (ArenaJoinHash hash = ArenaJoinHash.build(rows, 0, 2, -1, WINDOW, deadline()))
        {
            for (String k : keys)
                assertThat(render(hash.get(text(k)))).containsExactlyInAnyOrderElementsOf(render(expected(rows, 0, text(k))));
            assertThat(hash.get(text("abcd"))).isNull();
            assertThat(hash.get(text("c"))).isNull();
        }
    }

    @Test
    public void nullBuildKeyIsDroppedAndNullProbeFindsNothing() throws Exception
    {
        List<List<byte[]>> rows = new ArrayList<>();
        rows.add(Arrays.asList(null, text("dropped")));
        rows.add(Arrays.asList(intKey(1), text("kept")));

        try (ArenaJoinHash hash = ArenaJoinHash.build(rows, 0, 2, Integer.BYTES, WINDOW, deadline()))
        {
            assertThat(render(hash.get(intKey(1)))).isEqualTo(render(List.of(rows.get(1))));
            assertThat(hash.get(null)).isNull();
        }
    }

    @Test
    public void buildLargerThanWindowFailsAndReleasesScratch()
    {
        List<List<byte[]>> rows = new ArrayList<>();
        byte[] big = new byte[64 * 1024];
        for (int i = 0; i < 100; i++)
            rows.add(Arrays.asList(intKey(i), big));

        assertThatThrownBy(() -> ArenaJoinHash.build(rows, 0, 2, Integer.BYTES, WINDOW, deadline()))
            .isInstanceOf(ArenaCapacityException.class);
        assertThat(ArenaScratchPool.getInstance().getStats().committedBytes).isZero();
    }

    @Test
    public void getOrCreateIsNotSupported() throws Exception
    {
        try (ArenaJoinHash hash = ArenaJoinHash.build(List.of(), 0, 1, Integer.BYTES, WINDOW, deadline()))
        {
            assertThatThrownBy(() -> hash.getOrCreate(intKey(1))).isInstanceOf(UnsupportedOperationException.class);
            assertThat(hash.get(intKey(1))).isNull();
        }
    }

    private static List<List<byte[]>> expected(List<List<byte[]>> rows, int keyIndex, byte[] key)
    {
        List<List<byte[]>> out = new ArrayList<>();
        for (List<byte[]> row : rows)
            if (row.get(keyIndex) != null && Arrays.equals(row.get(keyIndex), key))
                out.add(row);
        return out;
    }

    // Render rows as hex strings so the multiset comparison checks the bytes, not array identity.
    private static List<String> render(List<List<byte[]>> rows)
    {
        List<String> out = new ArrayList<>();
        if (rows == null)
            return out;
        for (List<byte[]> row : rows)
        {
            List<String> cols = new ArrayList<>();
            for (byte[] col : row)
                cols.add(col == null ? "null" : Hex.bytesToHex(col));
            out.add(cols.toString());
        }
        return out;
    }

    private static byte[] intKey(int v)
    {
        return ByteBufferUtil.getArray(Int32Type.instance.decompose(v));
    }

    private static byte[] text(String s)
    {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }
}
