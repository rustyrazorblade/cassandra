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
import java.util.Collections;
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

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WINDOW_FUNCTION_ENABLED;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for the ROW_NUMBER window function, with SQLite as the reference engine:
 * {@code SELECT ck, v, ROW_NUMBER() OVER (ORDER BY v [ASC|DESC]) FROM t WHERE pk = 1}.
 *
 * <p>The rank is the post-sort position of the row inside the single buffered partition.  This test
 * seeds one partition with rows whose sort-key values are a random permutation of distinct integers,
 * into both Cassandra and SQLite, then compares the ranked output.  Because the rank is embedded in
 * each row, the comparison ignores row order: it proves the (ck, v, rank) mapping, not the physical
 * stream order, which {@code SelectWindowFunctionTest} already covers.  The rows are inserted in
 * clustering (ck) order, which is not the sort order, so a correct rank can never be the clustering
 * position.  A configurable burn (default 100K, {@code cassandra.test.window.burn.rows}) proves the
 * arena-backed window path holds one large partition and ranks it correctly at scale.</p>
 */
public class SelectWindowFunctionDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_WINDOW_BURN_ROWS.getInt();

    // The generated Cassandra table name for the current run.
    private String t;

    @Before
    public void enableWindow()
    {
        CQL_WINDOW_FUNCTION_ENABLED.setBoolean(true);
    }

    @After
    public void resetWindow()
    {
        CQL_WINDOW_FUNCTION_ENABLED.reset();
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Over several seeds, seeds one partition of distinct random v values into both engines and asserts
     * an exact match against SQLite for both ASC and DESC, ignoring row order.
     */
    @Test
    public void testDifferentialAscAndDescAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            List<Object[]> ascExpected = seedBothEngines(seed, 50, "ASC");
            assertRowsIgnoringOrder(execute(rankQuery("ASC")), ascExpected.toArray(new Object[0][]));

            List<Object[]> descExpected = seedBothEngines(seed, 50, "DESC");
            assertRowsIgnoringOrder(execute(rankQuery("DESC")), descExpected.toArray(new Object[0][]));
        }
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Ranks one partition of {@link #BURN_ROWS} rows and compares to SQLite as a multiset of canonical
     * row strings, which stays O(n) in memory at scale.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        List<Object[]> expected = seedBothEngines(20260922L, BURN_ROWS, "ASC");

        Map<String, Integer> expectedMultiset = new HashMap<>();
        for (Object[] r : expected)
            expectedMultiset.merge(canonical(r), 1, Integer::sum);

        Map<String, Integer> actualMultiset = new HashMap<>();
        int actualCount = 0;
        for (UntypedResultSet.Row r : execute(rankQuery("ASC")))
        {
            Object[] row = { r.getInt("ck"), r.getInt("v"), r.getLong("rn") };
            actualMultiset.merge(canonical(row), 1, Integer::sum);
            actualCount++;
        }

        assertEquals("ranked row count", expected.size(), actualCount);
        assertEquals("ranked row multiset", expectedMultiset, actualMultiset);

        // Re-run the query so a profiler samples the window path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(rankQuery("ASC"));
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Creates a table and seeds one partition (pk = 1) with n rows into both Cassandra and a fresh
     * SQLite oracle.  The sort-key value v is a random permutation of the distinct integers 0..n-1,
     * assigned in clustering (ck) order, so the storage order differs from the sorted order.  Returns
     * the expected ranked rows that SQLite computes for the given direction.
     */
    private List<Object[]> seedBothEngines(long seed, int n, String direction) throws Throwable
    {
        t = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Integer> values = new ArrayList<>(n);
        for (int i = 0; i < n; i++)
            values.add(i);
        Collections.shuffle(values, new Random(seed));

        List<Object[]> rows = new ArrayList<>(n);
        for (int ck = 0; ck < n; ck++)
            rows.add(new Object[]{ 1, ck, values.get(ck) });

        for (Object[] r : rows)
            execute("INSERT INTO " + fqn(t) + " (pk, ck, v) VALUES (?, ?, ?)", r[0], r[1], r[2]);

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t (pk INTEGER, ck INTEGER, v INTEGER, PRIMARY KEY (pk, ck))");
            oracle.insert("INSERT INTO t (pk, ck, v) VALUES (?, ?, ?)", rows);
            return oracle.query("SELECT ck, v, ROW_NUMBER() OVER (ORDER BY v " + direction + ")"
                                + " FROM t WHERE pk = 1",
                                Col.INT, Col.INT, Col.BIGINT);
        }
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String rankQuery(String direction)
    {
        return "SELECT ck, v, ROW_NUMBER() OVER (ORDER BY v " + direction + ") AS rn FROM " + fqn(t) + " WHERE pk = 1";
    }

    private static String canonical(Object[] row)
    {
        StringBuilder sb = new StringBuilder();
        for (Object o : row)
            sb.append(o).append('|');
        return sb.toString();
    }
}
