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
package org.apache.cassandra.test.microbench;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.selection.arena.ArenaAggregationOperator;
import org.apache.cassandra.cql3.selection.arena.ArenaOperatorPlan;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;

/**
 * Benchmark for the arena aggregation path.
 *
 * <p>The arena methods drive the REAL {@link org.apache.cassandra.cql3.selection.arena.ArenaAggregationOperator}
 * end to end.  The operator has no public programmatic entry other than
 * {@code execute(RowIterator, QueryOptions, Selection, ArenaOperatorPlan, ...)}, and its sort
 * (introsort over {@link org.apache.cassandra.cql3.selection.arena.ArenaRowComparator} against the
 * off-heap {@link org.apache.cassandra.cql3.selection.arena.ArenaRowBuffer}) is private to the
 * operator.  So the honest way to exercise it is a real single-partition CQL query.  This bench runs
 * an embedded server (like {@link ReadWriteBench}), buffers {@code rowCount} rows into ONE partition,
 * and issues {@code SELECT ck, t, n FROM ... WHERE pk = 1 ORDER BY t, n LIMIT ?}.  With the arena
 * aggregation flag on and a single-partition, non-clustering ORDER BY, the planner routes the query
 * to the arena, which leases scratch from {@link org.apache.cassandra.cql3.selection.arena.ArenaScratchPool},
 * appends every projected row off-heap, sorts by the (text, int) key through the real comparator,
 * applies the LIMIT, and materializes the result.
 *
 * <p>The sort key is deliberately two columns: a LOW-cardinality text column {@code t} and a wide
 * int column {@code n}.  Frequent ties on {@code t} force the comparator to fall through to {@code n},
 * so every sort does real per-column type-aware work on both a text and a numeric column.
 *
 * <p>DISTINCT is intentionally NOT benchmarked on the arena side: the arena has no DISTINCT/group
 * path today (see {@code ArenaOperatorPlan}: "DISTINCT and HAVING are not yet implemented").  Only
 * the on-heap {@link #heapDistinct()} baseline covers it.  The arena methods never fall back to the
 * on-heap path; if the arena did not own the query the numbers here would be meaningless, so the
 * query shape is fixed to one the arena provably owns.
 *
 * <p>The {@code operation} param is retained so existing run commands keep working.  It selects which
 * on-heap baseline is meaningful and does not change the arena query, which is always the real
 * ORDER BY + LIMIT the operator owns.
 *
 * Run with: ant microbench -Dbenchmark.name=ArenaAggregationBench -Djmh.args="-p rowCount=1000000"
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 4, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 8, time = 2, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2)
@State(Scope.Benchmark)
public class ArenaAggregationBench extends CQLTester
{
    // Fixed seeds so every run generates identical data and the numbers are comparable.
    private static final long HEAP_SEED = 42L;
    private static final long ARENA_SEED = 424242L;

    // Distinct text values; a small pool guarantees frequent ties on the leading sort column so the
    // comparator has to compare the second (int) key column too.
    private static final int TEXT_CARDINALITY = 200;

    @Param({"100000", "1000000"})
    int rowCount;

    @Param({"orderBy", "distinct"})
    String operation;

    private final int limit = 100;

    // On-heap baseline data: nested byte-array rows of three int columns (unchanged from the original).
    private List<List<byte[]>> rows;

    // Arena path: a fully-qualified query against a single big partition in an embedded server.
    private String arenaQuery;

    // Isolated arena path: pre-generated projected rows fed straight into the operator's
    // buffer/compare/sort, with no CQL parse/execute in the measured method.  Columns are
    // [0]=ck int, [1]=t text, [2]=n int; the sort key is (t, n).
    private static final int ISO_COLUMN_COUNT = 3;
    private List<List<byte[]>> arenaSyntheticRows;
    private ArenaOperatorPlan arenaSortPlan;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        // ---- On-heap baseline data (kept identical to the original bench) ----
        Random heapRand = new Random(HEAP_SEED);
        rows = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++)
        {
            List<byte[]> row = new ArrayList<>(3);
            // Column 0: partition key (always 1)
            row.add(Int32Type.instance.decompose(1).array());
            // Column 1: clustering key (sequential)
            row.add(Int32Type.instance.decompose(i).array());
            // Column 2: random value for sorting/dedup
            row.add(Int32Type.instance.decompose(heapRand.nextInt(rowCount / 10)).array());
            rows.add(row);
        }

        // ---- Embedded server + real single-partition table for the arena path ----
        CQLTester.setUpClass();
        // The flag is on by default, but set it explicitly so a stale JVM property cannot silently
        // route the query onto the on-heap path and turn this into a meaningless measurement.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = { 'class' : 'SimpleStrategy', "
                                         + "'replication_factor' : 1 } AND durable_writes = false");
        String table = createTable(keyspace, "CREATE TABLE %s (pk int, ck int, t text, n int, PRIMARY KEY (pk, ck))");
        String qualified = keyspace + '.' + table;

        String insert = "INSERT INTO " + qualified + " (pk, ck, t, n) VALUES (1, ?, ?, ?)";
        Random arenaRand = new Random(ARENA_SEED);
        for (int i = 0; i < rowCount; i++)
        {
            // Low-cardinality text -> many ties -> the comparator must also compare n.
            String t = "k" + (arenaRand.nextInt(TEXT_CARDINALITY));
            int n = arenaRand.nextInt(rowCount);
            execute(insert, i, t, n);
        }

        // Non-clustering ORDER BY on (text, int) in a single partition: the shape the arena owns.
        // LIMIT is applied by the arena AFTER the full sort.
        arenaQuery = "SELECT ck, t, n FROM " + qualified + " WHERE pk = 1 ORDER BY t, n LIMIT " + limit;

        // ---- Isolated arena vehicle: pre-encode the projected rows once ----
        Random isoRand = new Random(ARENA_SEED);
        arenaSyntheticRows = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++)
        {
            List<byte[]> row = new ArrayList<>(ISO_COLUMN_COUNT);
            row.add(Int32Type.instance.decompose(i).array());                                        // ck
            row.add(UTF8Type.instance.decompose("k" + isoRand.nextInt(TEXT_CARDINALITY)).array());   // t
            row.add(Int32Type.instance.decompose(isoRand.nextInt(rowCount)).array());                // n
            arenaSyntheticRows.add(row);
        }
        // Sort key: text column (index 1) then int column (index 2), both ascending.
        arenaSortPlan = ArenaOperatorPlan.forSort(List.of(1, 2),
                                                  List.<AbstractType<?>>of(UTF8Type.instance, Int32Type.instance),
                                                  List.of(false, false));
    }

    @TearDown(Level.Trial)
    public void teardown() throws IOException, ExecutionException, InterruptedException
    {
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.reset();
        CQLTester.cleanup();
    }

    /**
     * Arena-based sort + LIMIT (off-heap), driven through the REAL operator.
     *
     * <p>Executes a single-partition, non-clustering ORDER BY.  The planner routes this to
     * {@code ArenaAggregationOperator.execute}, which leases off-heap scratch, buffers every projected
     * row into {@code ArenaRowBuffer}, sorts by the (t, n) key through {@code ArenaRowComparator},
     * applies the LIMIT, and materializes the top rows.  Returning the result set stops JMH from
     * eliminating the work.
     */
    @Benchmark
    public UntypedResultSet arenaSortLimit() throws Throwable
    {
        return execute(arenaQuery);
    }

    /**
     * Arena sort + LIMIT in ISOLATION: buffer + compare + sort only, no CQL parse/execute.
     *
     * <p>Feeds the pre-encoded synthetic rows straight into the real operator via
     * {@link ArenaAggregationOperator#sortSyntheticRows}, which drives the same off-heap append,
     * {@code ArenaRowComparator}-backed introsort, and row extraction the query path uses.  This
     * removes parse/execute/iterate/project from the measurement, so a comparator or buffer change
     * shows a clean signal.  Returning the materialized rows defeats dead-code elimination.
     */
    @Benchmark
    public List<List<byte[]>> arenaSortIsolated()
    {
        return ArenaAggregationOperator.sortSyntheticRows(arenaSyntheticRows, ISO_COLUMN_COUNT, arenaSortPlan, limit);
    }

    /**
     * On-heap sort + LIMIT.
     * Materializes nested byte-array lists, sorts, takes first N.
     */
    @Benchmark
    public List<List<byte[]>> heapSortLimit()
    {
        List<List<byte[]>> copy = new ArrayList<>(rows);

        // Sort by column 2 (the random value)
        copy.sort((a, b) -> Int32Type.instance.compare(
            ByteBuffer.wrap(a.get(2)),
            ByteBuffer.wrap(b.get(2))));

        // Take first N
        return copy.subList(0, Math.min(limit, copy.size()));
    }

    /**
     * On-heap DISTINCT (HashSet).
     * Uses row hash + type-aware equality.
     *
     * <p>No arena counterpart exists: the arena has no DISTINCT/group path yet, so this baseline
     * stands alone rather than being paired with a faked arena distinct.
     */
    @Benchmark
    public List<List<byte[]>> heapDistinct()
    {
        Set<ByteBuffer> seen = new HashSet<>();
        List<List<byte[]>> result = new ArrayList<>();

        for (List<byte[]> row : rows)
        {
            // Dedup on column 2
            ByteBuffer key = ByteBuffer.wrap(row.get(2));
            if (seen.add(key))
            {
                result.add(row);
            }
        }

        return result;
    }
}
