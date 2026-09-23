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

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_CASE_EXPRESSION_ENABLED;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for the CASE projection expression, with SQLite as the reference engine.
 *
 * <p>SQLite and CQL share the CASE syntax and its semantics, so the test sends the same CASE
 * expression to both engines and compares the projected result.  The rules the test relies on match
 * in both engines:</p>
 * <ul>
 *   <li>A simple {@code CASE v WHEN ...} with a null operand matches no WHEN and takes ELSE.</li>
 *   <li>A searched {@code CASE WHEN v > 10 ...} with a null operand fails every predicate and takes ELSE.</li>
 *   <li>No ELSE and no matching branch yields NULL.</li>
 * </ul>
 *
 * <p>A configurable burn (default 100K, {@code cassandra.test.case_burn_rows}) proves the expression
 * path is correct at scale.</p>
 */
public class SelectCaseDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_CASE_BURN_ROWS.getInt();

    // The three CASE shapes the test exercises.  The same string goes to Cassandra and SQLite.
    private static final String SIMPLE = "CASE v WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'many' END";
    private static final String SEARCHED = "CASE WHEN v > 10 THEN 'big' WHEN v < 0 THEN 'neg' ELSE 'small' END";
    private static final String NO_ELSE = "CASE v WHEN 1 THEN 'one' WHEN 2 THEN 'two' END";

    // The generated Cassandra table name for the current run.
    private String t;

    @Before
    public void enableCase()
    {
        CQL_CASE_EXPRESSION_ENABLED.setBoolean(true);
    }

    @After
    public void resetCase()
    {
        CQL_CASE_EXPRESSION_ENABLED.reset();
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Over several seeds, seeds rows with a mix of values and nulls into both engines and asserts an
     * exact match against SQLite for the simple, searched, and no-ELSE CASE shapes.
     */
    @Test
    public void testDifferentialCaseAcrossManySeeds() throws Throwable
    {
        for (String expr : new String[]{ SIMPLE, SEARCHED, NO_ELSE })
        {
            for (long seed = 1; seed <= 15; seed++)
            {
                List<Object[]> expected = seedBothEngines(seed, 60, expr);
                assertRowsIgnoringOrder(execute(caseQuery(expr)), expected.toArray(new Object[0][]));
            }
        }
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Projects the simple CASE over {@link #BURN_ROWS} rows and compares to SQLite as a multiset of
     * canonical row strings, which stays O(n) in memory at scale.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        List<Object[]> expected = seedBothEngines(20260922L, BURN_ROWS, SIMPLE);

        Map<String, Integer> expectedMultiset = new HashMap<>();
        for (Object[] r : expected)
            expectedMultiset.merge(canonical(r), 1, Integer::sum);

        Map<String, Integer> actualMultiset = new HashMap<>();
        int actualCount = 0;
        for (UntypedResultSet.Row r : execute(caseQuery(SIMPLE)))
        {
            Object[] row = { r.getInt("k"), r.has("r") ? r.getString("r") : null };
            actualMultiset.merge(canonical(row), 1, Integer::sum);
            actualCount++;
        }

        assertEquals("projected row count", expected.size(), actualCount);
        assertEquals("projected row multiset", expectedMultiset, actualMultiset);

        // Re-run the query so a profiler samples the expression path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(caseQuery(SIMPLE));
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Creates a table and seeds n rows into both Cassandra and a fresh SQLite oracle.  The value v is a
     * random integer in the range -5..14, with roughly one row in ten set to null, so the data exercises
     * every CASE branch and the null-operand fall-through.  Returns the expected projected rows.
     */
    private List<Object[]> seedBothEngines(long seed, int n, String expr) throws Throwable
    {
        t = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        Random rnd = new Random(seed);
        List<Object[]> rows = new ArrayList<>(n);
        for (int k = 0; k < n; k++)
        {
            Integer v = rnd.nextInt(10) == 0 ? null : rnd.nextInt(20) - 5;
            rows.add(new Object[]{ k, v });
        }

        for (Object[] r : rows)
            execute("INSERT INTO " + fqn(t) + " (k, v) VALUES (?, ?)", r[0], r[1]);

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t (k INTEGER PRIMARY KEY, v INTEGER)");
            oracle.insert("INSERT INTO t (k, v) VALUES (?, ?)", rows);
            return oracle.query("SELECT k, " + expr + " AS r FROM t", Col.INT, Col.TEXT);
        }
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String caseQuery(String expr)
    {
        return "SELECT k, " + expr + " AS r FROM " + fqn(t);
    }

    private static String canonical(Object[] row)
    {
        StringBuilder sb = new StringBuilder();
        for (Object o : row)
            sb.append(o).append('|');
        return sb.toString();
    }
}
