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
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.cql3.oracle.SqliteOracle.Col;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_SUBQUERY_ENABLED;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for the uncorrelated IN-subquery on the partition key, with SQLite as the
 * reference engine: {@code SELECT ... FROM outer WHERE pk IN (SELECT proj FROM inner)}.
 *
 * <p>The subquery result is the outer rows whose {@code pk} is in the distinct, non-null set of the
 * inner projected values.  This test seeds the same rows into Cassandra and SQLite, runs both queries,
 * and compares.  The inner projects a regular (nullable) column, so null-skip and duplicate inner
 * values are exercised.  SQLite and CQL agree here: {@code x IN (set)} is true only for a non-null
 * match, so a null in the set does not match and an all-null inner set yields no rows.</p>
 *
 * <p>A configurable burn (default 100K, {@code cassandra.test.subquery.burn.rows}) proves the subquery
 * path and SQLite agree at scale.</p>
 */
public class SelectSubqueryDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_SUBQUERY_BURN_ROWS.getInt();

    // The generated Cassandra table names for the current run.
    private String inner;
    private String outer;

    @Before
    public void enableSubqueries()
    {
        CQL_SUBQUERY_ENABLED.setBoolean(true);
    }

    @After
    public void resetSubqueries()
    {
        CQL_SUBQUERY_ENABLED.reset();
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Runs the subquery over several seeds at a small scale and asserts an exact match against SQLite,
     * ignoring row order.  A tight key domain forces heavy overlap and many duplicate inner values; the
     * null fraction exercises the null-skip rule.
     */
    @Test
    public void testDifferentialAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            List<Object[]> expected = seedBothEngines(seed, 80, 50, 0.15);
            assertRowsIgnoringOrder(execute(subqueryQuery()), expected.toArray(new Object[0][]));
        }
    }

    /**
     * An inner set that projects only nulls yields no IN entries, so the subquery returns nothing even
     * though the outer table is full.  SQLite agrees the expected result is empty.
     */
    @Test
    public void testDifferentialAllNullInnerYieldsEmpty() throws Throwable
    {
        List<Object[]> expected = seedBothEngines(7, 30, 40, 1.0);
        assertEquals(0, expected.size());
        assertEmpty(execute(subqueryQuery()));
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Scales both tables to {@link #BURN_ROWS} and compares the subquery result to SQLite as a set of
     * pk values.  The outer pk is unique, so a set comparison is exact.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        List<Object[]> expected = seedBothEngines(20260922L, BURN_ROWS, BURN_ROWS, 0.10);

        Set<Integer> expectedPks = new HashSet<>();
        for (Object[] r : expected)
            expectedPks.add((Integer) r[0]);

        Set<Integer> actualPks = new HashSet<>();
        int actualCount = 0;
        for (UntypedResultSet.Row r : execute(subqueryQuery()))
        {
            actualPks.add(r.getInt("pk"));
            actualCount++;
        }

        assertEquals("no duplicate outer rows", expectedPks.size(), actualCount);
        assertEquals("matched pk set", expectedPks, actualPks);

        // Re-run the query so a profiler samples the subquery path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(subqueryQuery());
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Seeds the outer table with one row per pk in [0, keyDomain) and the inner table with innerCount
     * rows whose projected column is random (or null), into both Cassandra and a fresh SQLite oracle.
     * Returns the expected outer rows that SQLite computes.
     */
    private List<Object[]> seedBothEngines(long seed, int innerCount, int keyDomain, double nullFraction) throws Throwable
    {
        inner = createTable("CREATE TABLE %s (k int PRIMARY KEY, proj int)");
        outer = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");

        List<Object[]> outerRows = new ArrayList<>(keyDomain);
        for (int pk = 0; pk < keyDomain; pk++)
            outerRows.add(new Object[]{ pk, pk * 10 });

        Random rnd = new Random(seed);
        List<Object[]> innerRows = new ArrayList<>(innerCount);
        for (int k = 0; k < innerCount; k++)
        {
            Integer proj = rnd.nextDouble() < nullFraction ? null : rnd.nextInt(keyDomain);
            innerRows.add(new Object[]{ k, proj });
        }

        // Insert into Cassandra.
        for (Object[] r : outerRows)
            execute("INSERT INTO " + fqn(outer) + " (pk, v) VALUES (?, ?)", r[0], r[1]);
        for (Object[] r : innerRows)
            execute("INSERT INTO " + fqn(inner) + " (k, proj) VALUES (?, ?)", r[0], r[1]);

        // Insert into SQLite and let it compute the subquery.  Its table names avoid the INNER/OUTER
        // SQL keywords.
        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t_inner (k INTEGER PRIMARY KEY, proj INTEGER)");
            oracle.ddl("CREATE TABLE t_outer (pk INTEGER PRIMARY KEY, v INTEGER)");
            oracle.insert("INSERT INTO t_outer (pk, v) VALUES (?, ?)", outerRows);
            oracle.insert("INSERT INTO t_inner (k, proj) VALUES (?, ?)", innerRows);
            return oracle.query("SELECT pk, v FROM t_outer WHERE pk IN (SELECT proj FROM t_inner)",
                                Col.INT, Col.INT);
        }
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String subqueryQuery()
    {
        return "SELECT pk, v FROM " + fqn(outer) + " WHERE pk IN (SELECT proj FROM " + fqn(inner) + ')';
    }
}
