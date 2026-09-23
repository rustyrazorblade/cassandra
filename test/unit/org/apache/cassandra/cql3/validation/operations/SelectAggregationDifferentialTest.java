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
package org.apache.cassandra.cql3.validation.operations;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.cql3.oracle.SqliteOracle.Col;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for partition aggregation, with SQLite as the reference engine:
 * {@code SELECT g, SUM(v), COUNT(v), MIN(v), MAX(v) FROM t WHERE pk = 1 GROUP BY pk, g}.
 *
 * <p>The test seeds one partition into both Cassandra and SQLite, then compares the grouped
 * aggregate result.  The column {@code v} is a bigint, so {@code SUM}, {@code MIN}, and {@code MAX}
 * all map to a Java Long and compare directly against SQLite.  The value {@code v} is never null on
 * purpose: CQL {@code SUM} over an all-null group returns 0, but SQLite returns NULL.  That is a known
 * semantic difference, not a defect under test, so the test avoids it.</p>
 *
 * <p>A configurable burn (default 100K, {@code cassandra.test.aggregation_burn_rows}) spreads the rows
 * across many groups and proves the aggregation path is correct at scale.</p>
 */
public class SelectAggregationDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_AGGREGATION_BURN_ROWS.getInt();

    // The generated Cassandra table name for the current run.
    private String t;

    @Before
    public void enableAggregation()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
    }

    @After
    public void resetAggregation()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.reset();
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Over several seeds, seeds one partition with rows spread across a handful of groups and asserts an
     * exact match against SQLite, ignoring row order (each row carries its own group key).
     */
    @Test
    public void testDifferentialGroupByAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            List<Object[]> expected = seedBothEngines(seed, 200, 8);
            assertRowsIgnoringOrder(execute(groupByQuery()), expected.toArray(new Object[0][]));
        }
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Aggregates {@link #BURN_ROWS} rows spread across many groups and compares to SQLite as a multiset
     * of canonical row strings, which stays O(n) in memory at scale.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        List<Object[]> expected = seedBothEngines(20260922L, BURN_ROWS, 100);

        Map<String, Integer> expectedMultiset = new HashMap<>();
        for (Object[] r : expected)
            expectedMultiset.merge(canonical(r), 1, Integer::sum);

        Map<String, Integer> actualMultiset = new HashMap<>();
        int actualCount = 0;
        for (UntypedResultSet.Row r : execute(groupByQuery()))
        {
            Object[] row = { r.getInt("g"),
                             r.getLong("sum_v"),
                             r.getLong("count_v"),
                             r.getLong("min_v"),
                             r.getLong("max_v") };
            actualMultiset.merge(canonical(row), 1, Integer::sum);
            actualCount++;
        }

        assertEquals("group count", expected.size(), actualCount);
        assertEquals("grouped aggregate multiset", expectedMultiset, actualMultiset);

        // Re-run the query so a profiler samples the aggregation path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(groupByQuery());
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Creates a table and seeds one partition (pk = 1) with n rows into both Cassandra and a fresh
     * SQLite oracle.  Each row lands in a random group g in the range 0..groups-1, with a random
     * non-negative bigint value v.  Returns the expected grouped rows that SQLite computes.
     */
    private List<Object[]> seedBothEngines(long seed, int n, int groups) throws Throwable
    {
        t = createTable("CREATE TABLE %s (pk int, g int, ck int, v bigint, PRIMARY KEY (pk, g, ck))");

        Random rnd = new Random(seed);
        List<Object[]> rows = new ArrayList<>(n);
        for (int ck = 0; ck < n; ck++)
            rows.add(new Object[]{ 1, rnd.nextInt(groups), ck, (long) rnd.nextInt(1000) });

        for (Object[] r : rows)
            execute("INSERT INTO " + fqn(t) + " (pk, g, ck, v) VALUES (?, ?, ?, ?)", r[0], r[1], r[2], r[3]);

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t (pk INTEGER, g INTEGER, ck INTEGER, v INTEGER, PRIMARY KEY (pk, g, ck))");
            oracle.insert("INSERT INTO t (pk, g, ck, v) VALUES (?, ?, ?, ?)", rows);
            return oracle.query("SELECT g, SUM(v), COUNT(v), MIN(v), MAX(v)"
                                + " FROM t WHERE pk = 1 GROUP BY g",
                                Col.INT, Col.BIGINT, Col.BIGINT, Col.BIGINT, Col.BIGINT);
        }
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String groupByQuery()
    {
        return "SELECT g, SUM(v) AS sum_v, COUNT(v) AS count_v, MIN(v) AS min_v, MAX(v) AS max_v"
               + " FROM " + fqn(t) + " WHERE pk = 1 GROUP BY pk, g";
    }

    private static String canonical(Object[] row)
    {
        StringBuilder sb = new StringBuilder();
        for (Object o : row)
            sb.append(o).append('|');
        return sb.toString();
    }
}
