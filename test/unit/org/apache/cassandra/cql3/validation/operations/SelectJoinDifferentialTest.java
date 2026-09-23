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

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_MAX_ROWS;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for the broadcast hash JOIN, with SQLite as the reference engine.
 *
 * <p>The existing {@code SelectJoinTest} checks the join against hand-built expected rows.  This test
 * proves the join over random data instead.  It seeds two tables with a reproducible RNG into both
 * Cassandra and an in-memory SQLite database, runs the CQL join and the equivalent SQL join, and
 * compares the two result sets.  SQLite is an independent SQL engine, so a shared bug cannot hide.</p>
 *
 * <p>The schema is a probe table {@code t1(id int PK, ref int, pval text)} and a build table
 * {@code t2(bid int, sub int, bval text, PRIMARY KEY (bid, sub))}.  The join is on {@code t1.ref =
 * t2.bid}.  {@code ref} is nullable, so null join keys are exercised; the {@code (bid, sub)} key lets
 * many build rows share one {@code bid}, so one-to-many and many-to-many fan-out are exercised.  The
 * output row is {@code (id, ref, pval, bid, sub, bval)}: the probe's selected columns, then the build's
 * {@code SELECT *} columns.</p>
 *
 * <p>The burn test scales to a configurable row count (default 100000, per TESTING.md).  Set
 * {@code -Dcassandra.test.join.burn.rows=<n>} to change it.</p>
 */
public class SelectJoinDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_JOIN_BURN_ROWS.getInt();

    // The generated Cassandra table names for the current run.
    private String t1;
    private String t2;

    @Before
    public void enableJoin()
    {
        CQL_JOIN_ENABLED.setBoolean(true);
    }

    @After
    public void resetJoin()
    {
        CQL_JOIN_ENABLED.reset();
        CQL_JOIN_MAX_ROWS.reset();
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Runs the join over several seeds at a small scale and asserts an exact match against SQLite,
     * ignoring row order.  A tight key domain relative to the row counts forces frequent collisions and
     * fan-out: misses, one-to-one, one-to-many, and many-to-many.
     */
    @Test
    public void testDifferentialAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            List<Object[]> expected = seedBothEngines(seed, 60, 40, 15, 0.15);
            assertRowsIgnoringOrder(execute(joinQuery()), expected.toArray(new Object[0][]));
        }
    }

    /**
     * A degenerate key domain of one: every non-null probe row matches every build row, the full cross
     * product.  This is the worst-case fan-out and SQLite must still agree exactly.
     */
    @Test
    public void testDifferentialSingleKeyCrossProduct() throws Throwable
    {
        List<Object[]> expected = seedBothEngines(99, 25, 20, 1, 0.10);
        assertRowsIgnoringOrder(execute(joinQuery()), expected.toArray(new Object[0][]));
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Scales the join to {@link #BURN_ROWS} probe rows and half as many build rows.  The row cap is
     * disabled so scale alone drives the test.  Both result sets are compared as a multiset of canonical
     * row strings, which stays O(n) in memory at scale.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        CQL_JOIN_MAX_ROWS.setInt(0); // disable the cap; this test is about scale, not the guard

        int probeCount = BURN_ROWS;
        int buildCount = BURN_ROWS / 2;
        // A wide key domain keeps the output near probeCount rather than exploding into a cross product.
        List<Object[]> expected = seedBothEngines(20260922L, probeCount, buildCount, buildCount, 0.10);

        Map<String, Integer> expectedMultiset = new HashMap<>();
        for (Object[] r : expected)
            expectedMultiset.merge(canonical(r), 1, Integer::sum);

        Map<String, Integer> actualMultiset = new HashMap<>();
        int actualCount = 0;
        for (UntypedResultSet.Row r : execute(joinQuery()))
        {
            Object[] row = { r.getInt("id"), r.getInt("ref"), r.getString("pval"),
                             r.getInt("bid"), r.getInt("sub"), r.getString("bval") };
            actualMultiset.merge(canonical(row), 1, Integer::sum);
            actualCount++;
        }

        assertEquals("joined row count", expected.size(), actualCount);
        assertEquals("joined row multiset", expectedMultiset, actualMultiset);

        // Re-run the query so a profiler samples the join path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(joinQuery());
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Generates reproducible random probe and build rows, inserts the same rows into Cassandra and into
     * a fresh SQLite oracle, then returns the expected join output that SQLite computes.  The Cassandra
     * tables are left in place for the caller to query.
     *
     * @param seed         RNG seed, so a failure reproduces exactly.
     * @param probeCount   number of probe (t1) rows; ids are 0..probeCount-1.
     * @param buildCount   number of build (t2) rows.
     * @param keyDomain    join keys are drawn from [0, keyDomain); a small domain forces fan-out.
     * @param nullFraction fraction of probe rows whose ref is null (dropped by the INNER join).
     */
    private List<Object[]> seedBothEngines(long seed, int probeCount, int buildCount,
                                           int keyDomain, double nullFraction) throws Throwable
    {
        t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        t2 = createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");

        Random rnd = new Random(seed);

        List<Object[]> probe = new ArrayList<>(probeCount);
        for (int id = 0; id < probeCount; id++)
        {
            Integer ref = rnd.nextDouble() < nullFraction ? null : rnd.nextInt(keyDomain);
            probe.add(new Object[]{ id, ref, "p" + id });
        }

        List<Object[]> build = new ArrayList<>(buildCount);
        for (int sub = 0; sub < buildCount; sub++)
            build.add(new Object[]{ rnd.nextInt(keyDomain), sub, "b" + sub });

        // Insert the same rows into Cassandra.
        String insT1 = "INSERT INTO " + fqn(t1) + " (id, ref, pval) VALUES (?, ?, ?)";
        for (Object[] r : probe)
            execute(insT1, r[0], r[1], r[2]);
        String insT2 = "INSERT INTO " + fqn(t2) + " (bid, sub, bval) VALUES (?, ?, ?)";
        for (Object[] r : build)
            execute(insT2, r[0], r[1], r[2]);

        // Insert the same rows into SQLite and let it compute the join.
        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t1 (id INTEGER PRIMARY KEY, ref INTEGER, pval TEXT)");
            oracle.ddl("CREATE TABLE t2 (bid INTEGER, sub INTEGER, bval TEXT, PRIMARY KEY (bid, sub))");
            oracle.insert("INSERT INTO t1 (id, ref, pval) VALUES (?, ?, ?)", probe);
            oracle.insert("INSERT INTO t2 (bid, sub, bval) VALUES (?, ?, ?)", build);
            return oracle.query("SELECT t1.id, t1.ref, t1.pval, t2.bid, t2.sub, t2.bval"
                                + " FROM t1 JOIN t2 ON t1.ref = t2.bid",
                                Col.INT, Col.INT, Col.TEXT, Col.INT, Col.INT, Col.TEXT);
        }
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String joinQuery()
    {
        // The ON clause references columns by the simple table name, as the join grammar requires.
        return "SELECT id, ref, pval FROM " + fqn(t1) + " JOIN " + fqn(t2) + " ON " + t1 + ".ref = " + t2 + ".bid";
    }

    private static String canonical(Object[] row)
    {
        StringBuilder sb = new StringBuilder();
        for (Object o : row)
            sb.append(o).append('|');
        return sb.toString();
    }
}
