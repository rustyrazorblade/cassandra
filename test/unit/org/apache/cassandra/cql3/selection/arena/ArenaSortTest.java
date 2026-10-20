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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link ArenaSort} on a one-column int key: the full sort, the top-K branch, the heap sort
 * fallback, and the checkpoint.  The larger generated cases are in {@link ArenaResidentSortPropertyTest}
 * and {@link ArenaResidentSortBurnTest}.
 */
public class ArenaSortTest
{
    private static final long WINDOW = 8L * 1024 * 1024;

    private static final List<Integer> KEY = List.of(0);
    private static final List<AbstractType<?>> KEY_TYPE = List.of(Int32Type.instance);
    private static final List<Boolean> ASC = List.of(false);
    private static final List<Boolean> DESC = List.of(true);

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(2);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(WINDOW);
    }

    @Test
    public void fullSortMatchesListSort()
    {
        List<Integer> values = randomInts(5000, 42);
        List<Integer> expected = new ArrayList<>(values);
        Collections.sort(expected);

        assertThat(decode(sort(values, ASC, 0, null))).isEqualTo(expected);
    }

    @Test
    public void descendingKeySortsLargestFirst()
    {
        List<Integer> values = randomInts(2000, 7);
        List<Integer> expected = new ArrayList<>(values);
        expected.sort(Collections.reverseOrder());

        assertThat(decode(sort(values, DESC, 0, null))).isEqualTo(expected);
    }

    @Test
    public void limitReturnsTheSmallestRowsInOrder()
    {
        List<Integer> values = randomInts(5000, 99);
        List<Integer> expected = new ArrayList<>(values);
        Collections.sort(expected);

        assertThat(decode(sort(values, ASC, 25, null))).isEqualTo(expected.subList(0, 25));
    }

    @Test
    public void limitAtOrAboveRowCountSortsEveryRow()
    {
        List<Integer> values = randomInts(100, 3);
        List<Integer> expected = new ArrayList<>(values);
        Collections.sort(expected);

        assertThat(decode(sort(values, ASC, 100, null))).isEqualTo(expected);
        assertThat(decode(sort(values, ASC, 1000, null))).isEqualTo(expected);
    }

    // Equal keys send every Lomuto partition to one side, so the depth limit runs out and the heap sort
    // fallback does the work.
    @Test
    public void manyEqualKeysUseHeapSortFallbackAndStaySorted()
    {
        List<Integer> values = new ArrayList<>();
        for (int i = 0; i < 4000; i++)
            values.add(i % 50 == 0 ? i : 7);
        List<Integer> expected = new ArrayList<>(values);
        Collections.sort(expected);

        assertThat(decode(sort(values, ASC, 0, null))).isEqualTo(expected);
    }

    @Test
    public void emptyAndSingleRowBuffersAreUnchanged()
    {
        assertThat(sort(List.of(), ASC, 0, null)).isEmpty();
        assertThat(decode(sort(List.of(5), ASC, 0, null))).containsExactly(5);
    }

    @Test
    public void checkpointRunsAtTheStartAndDuringALargeSort()
    {
        AtomicInteger calls = new AtomicInteger();
        sort(List.of(), ASC, 0, calls::incrementAndGet);
        assertThat(calls.get()).isEqualTo(1);

        calls.set(0);
        sort(randomInts(20000, 11), ASC, 0, calls::incrementAndGet);
        assertThat(calls.get()).isGreaterThan(1);

        calls.set(0);
        sort(randomInts(20000, 12), ASC, 10, calls::incrementAndGet);
        // One call at the start, then one per CHECK_INTERVAL rows scanned past the first k.
        assertThat(calls.get()).isEqualTo(1 + (20000 - 10 + ArenaSort.CHECK_INTERVAL - 1) / ArenaSort.CHECK_INTERVAL);
    }

    @Test
    public void checkpointExceptionStopsTheSort()
    {
        AtomicInteger calls = new AtomicInteger();
        Runnable failSecond = () -> {
            if (calls.incrementAndGet() == 2)
                throw new IllegalStateException("stop");
        };

        assertThatThrownBy(() -> sort(randomInts(20000, 13), ASC, 0, failSecond))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("stop");
        assertThat(calls.get()).isEqualTo(2);
    }

    private static List<List<byte[]>> sort(List<Integer> values, List<Boolean> reversed, int limit, Runnable checkpoint)
    {
        List<List<byte[]>> rows = new ArrayList<>(values.size());
        for (Integer v : values)
            rows.add(Collections.singletonList(toBytes(Int32Type.instance.decompose(v))));
        return ArenaSortRows.sort(rows, 1, KEY, KEY_TYPE, reversed, limit, checkpoint);
    }

    private static List<Integer> decode(List<List<byte[]>> rows)
    {
        List<Integer> out = new ArrayList<>(rows.size());
        for (List<byte[]> row : rows)
            out.add(Int32Type.instance.compose(ByteBuffer.wrap(row.get(0))));
        return out;
    }

    private static List<Integer> randomInts(int n, long seed)
    {
        Random rnd = new Random(seed);
        List<Integer> out = new ArrayList<>(n);
        for (int i = 0; i < n; i++)
            out.add(rnd.nextInt());
        return out;
    }

    private static byte[] toBytes(ByteBuffer bb)
    {
        byte[] out = new byte[bb.remaining()];
        bb.duplicate().get(out);
        return out;
    }
}
