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
import java.util.List;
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
 * Differential oracle for the arena-backed ORDER BY on a non-clustering column, with SQLite as the
 * reference engine: {@code SELECT ck, v FROM t WHERE pk = 1 ORDER BY v [ASC|DESC]}.
 *
 * <p>Order is the point of this feature, so the test compares the two result sequences in order, not
 * as multisets.  To keep the order unambiguous, the value v is a permutation of distinct integers, so
 * no tie-break rule can affect the sequence.</p>
 *
 * <p>One semantic differs between the two engines and the test controls for it: Cassandra places nulls
 * first for BOTH ASC and DESC, but SQLite places nulls last on DESC by default.  The null-ordering test
 * therefore tells SQLite {@code NULLS FIRST} explicitly, so the oracle matches Cassandra.</p>
 *
 * <p>A configurable burn (default 100K, {@code cassandra.test.order_by_burn_rows}) sorts one large
 * partition and proves the arena sort is correct at scale.</p>
 */
public class SelectArenaOrderByDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_ORDER_BY_BURN_ROWS.getInt();

    // The generated Cassandra table name for the current run.
    private String t;

    @Before
    public void enableArena()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
    }

    @After
    public void resetArena()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.reset();
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Over several seeds, sorts a partition of distinct random v values in both engines and asserts an
     * exact in-order match against SQLite for both ASC and DESC.
     */
    @Test
    public void testDifferentialOrderByAscAndDescAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            seedDistinct(seed, 60);
            assertOrdered("ASC");
            assertOrdered("DESC");
        }
    }

    // --- Null ordering ------------------------------------------------------------------------------

    /**
     * Confirms Cassandra places a null value first for both ASC and DESC, matching SQLite when the
     * oracle is told NULLS FIRST.  A single null row avoids any null-null tie.
     */
    @Test
    public void testDifferentialNullsFirstBothDirections() throws Throwable
    {
        t = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        // Distinct non-null values plus one null; ck is the insertion order.
        List<Object[]> rows = new ArrayList<>();
        rows.add(new Object[]{ 1, 0, null });
        rows.add(new Object[]{ 1, 1, 5 });
        rows.add(new Object[]{ 1, 2, 2 });
        rows.add(new Object[]{ 1, 3, 8 });
        rows.add(new Object[]{ 1, 4, 1 });
        rows.add(new Object[]{ 1, 5, 9 });

        seedRows(rows);

        for (String dir : new String[]{ "ASC", "DESC" })
        {
            List<Object[]> expected = oracle(rows, "SELECT ck, v FROM t WHERE pk = 1 ORDER BY v " + dir + " NULLS FIRST");
            assertRowsInOrder(execute(orderByQuery(dir)), expected);
        }
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Sorts one partition of {@link #BURN_ROWS} distinct values ascending and compares to SQLite in
     * order, element by element, which stays O(n) in memory at scale.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        List<Object[]> expected = seedDistinct(20260922L, BURN_ROWS);
        assertRowsInOrder(execute(orderByQuery("ASC")), expected);
        // seedDistinct returns the ASC oracle; the ASC assertion above uses it.
        assertEquals("expected burn size", BURN_ROWS, expected.size());

        // Re-run the query so a profiler samples the sort path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(orderByQuery("ASC"));
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Creates a table and seeds one partition (pk = 1) with n rows whose v values are a permutation of
     * the distinct integers 0..n-1, assigned in clustering (ck) order.  The storage order therefore
     * differs from the sorted order.  Returns the ASC-sorted oracle result for convenience.
     */
    private List<Object[]> seedDistinct(long seed, int n) throws Throwable
    {
        t = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Integer> values = new ArrayList<>(n);
        for (int i = 0; i < n; i++)
            values.add(i);
        Collections.shuffle(values, new Random(seed));

        List<Object[]> rows = new ArrayList<>(n);
        for (int ck = 0; ck < n; ck++)
            rows.add(new Object[]{ 1, ck, values.get(ck) });

        seedRows(rows);
        return oracle(rows, "SELECT ck, v FROM t WHERE pk = 1 ORDER BY v ASC");
    }

    // Inserts the rows into the current Cassandra table.
    private void seedRows(List<Object[]> rows) throws Throwable
    {
        for (Object[] r : rows)
            execute("INSERT INTO " + fqn(t) + " (pk, ck, v) VALUES (?, ?, ?)", r[0], r[1], r[2]);
    }

    // Runs the given SQL against a fresh SQLite oracle seeded with the same rows.
    private List<Object[]> oracle(List<Object[]> rows, String sql)
    {
        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t (pk INTEGER, ck INTEGER, v INTEGER, PRIMARY KEY (pk, ck))");
            oracle.insert("INSERT INTO t (pk, ck, v) VALUES (?, ?, ?)", rows);
            return oracle.query(sql, Col.INT, Col.INT);
        }
    }

    private void assertOrdered(String direction) throws Throwable
    {
        List<Object[]> expected = oracle(currentRows(), "SELECT ck, v FROM t WHERE pk = 1 ORDER BY v " + direction);
        assertRowsInOrder(execute(orderByQuery(direction)), expected);
    }

    // Reads the rows just seeded back out of Cassandra in storage order, to reseed the oracle.
    private List<Object[]> currentRows() throws Throwable
    {
        List<Object[]> rows = new ArrayList<>();
        for (UntypedResultSet.Row r : execute("SELECT pk, ck, v FROM " + fqn(t) + " WHERE pk = 1"))
            rows.add(new Object[]{ r.getInt("pk"), r.getInt("ck"), r.has("v") ? r.getInt("v") : null });
        return rows;
    }

    // Compares the Cassandra result to the oracle sequence in order.
    private void assertRowsInOrder(UntypedResultSet actual, List<Object[]> expected)
    {
        int i = 0;
        List<String> actualSeq = new ArrayList<>();
        for (UntypedResultSet.Row r : actual)
        {
            Object[] row = { r.has("ck") ? r.getInt("ck") : null, r.has("v") ? r.getInt("v") : null };
            actualSeq.add(canonical(row));
            i++;
        }
        List<String> expectedSeq = new ArrayList<>(expected.size());
        for (Object[] row : expected)
            expectedSeq.add(canonical(row));
        assertEquals("ordered sequence", expectedSeq, actualSeq);
        assertEquals("row count", expected.size(), i);
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String orderByQuery(String direction)
    {
        return "SELECT ck, v FROM " + fqn(t) + " WHERE pk = 1 ORDER BY v " + direction;
    }

    private static String canonical(Object[] row)
    {
        StringBuilder sb = new StringBuilder();
        for (Object o : row)
            sb.append(o).append('|');
        return sb.toString();
    }
}
