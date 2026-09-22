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

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;

import static org.junit.Assert.assertEquals;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_MAX_ROWS;

/**
 * Differential oracle for the broadcast hash JOIN.
 *
 * <p>The existing {@code SelectJoinTest} checks the join against hand-built expected rows.  This test
 * proves the join over random data instead.  It seeds two tables with a reproducible RNG, runs the CQL
 * join, and compares the result against an independent hash-join oracle computed in this test.  The
 * oracle is a separate implementation, so a shared bug cannot hide.</p>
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
    private static final int BURN_ROWS = Integer.getInteger("cassandra.test.join.burn.rows", 100_000);

    // The generated table names for the current run; set by createProbeAndBuildTables.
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

    /** A single generated probe row: a unique id, a nullable join key ref, and a text payload. */
    private static final class ProbeRow
    {
        final int id;
        final Integer ref;
        final String pval;

        ProbeRow(int id, Integer ref, String pval)
        {
            this.id = id;
            this.ref = ref;
            this.pval = pval;
        }
    }

    /** A single generated build row: a join key bid, a unique clustering sub, and a text payload. */
    private static final class BuildRow
    {
        final int bid;
        final int sub;
        final String bval;

        BuildRow(int bid, int sub, String bval)
        {
            this.bid = bid;
            this.sub = sub;
            this.bval = bval;
        }
    }

    // --- Correctness over random data --------------------------------------------------------------

    /**
     * Runs the join over several seeds at a small scale and asserts an exact match against the oracle,
     * ignoring row order.  A range of key domains and null fractions exercises misses, one-to-one,
     * one-to-many, and many-to-many fan-out.
     */
    @Test
    public void testDifferentialAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            // A tight key domain relative to the row counts forces frequent collisions and fan-out.
            List<Object[]> expected = runAndComputeOracle(seed, 60, 40, 15, 0.15);
            String q = joinQuery();
            assertRowsIgnoringOrder(execute(q), expected.toArray(new Object[0][]));
        }
    }

    /**
     * A degenerate key domain of one: every non-null probe row matches every build row, the full cross
     * product.  This is the worst-case fan-out and the oracle must still match exactly.
     */
    @Test
    public void testDifferentialSingleKeyCrossProduct() throws Throwable
    {
        List<Object[]> expected = runAndComputeOracle(99, 25, 20, 1, 0.10);
        assertRowsIgnoringOrder(execute(joinQuery()), expected.toArray(new Object[0][]));
    }

    // --- Burn (configurable, default 100K) ---------------------------------------------------------

    /**
     * Scales the join to {@link #BURN_ROWS} probe rows and half as many build rows.  The row cap is
     * disabled so scale alone drives the test.  The result is compared to the oracle as a multiset of
     * canonical row strings, which stays O(n) in memory at scale.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        CQL_JOIN_MAX_ROWS.setInt(0); // disable the cap; this test is about scale, not the guard

        int probeCount = BURN_ROWS;
        int buildCount = BURN_ROWS / 2;
        // A wide key domain keeps the output near probeCount rather than exploding into a cross product.
        List<Object[]> expected = runAndComputeOracle(20260922L, probeCount, buildCount, buildCount, 0.10);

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
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Seeds t1 and t2 with reproducible random data, then returns the expected join output computed by
     * an independent in-test hash join.  The tables are left in place for the caller to query.
     *
     * @param seed         RNG seed, so a failure reproduces exactly.
     * @param probeCount   number of probe (t1) rows; ids are 0..probeCount-1.
     * @param buildCount   number of build (t2) rows.
     * @param keyDomain    join keys are drawn from [0, keyDomain); a small domain forces fan-out.
     * @param nullFraction fraction of probe rows whose ref is null (dropped by the INNER join).
     */
    private List<Object[]> runAndComputeOracle(long seed, int probeCount, int buildCount,
                                               int keyDomain, double nullFraction) throws Throwable
    {
        createProbeAndBuildTables();
        Random rnd = new Random(seed);

        List<ProbeRow> probe = new ArrayList<>(probeCount);
        for (int id = 0; id < probeCount; id++)
        {
            Integer ref = rnd.nextDouble() < nullFraction ? null : rnd.nextInt(keyDomain);
            ProbeRow row = new ProbeRow(id, ref, "p" + id);
            probe.add(row);
            if (row.ref == null)
                execute("INSERT INTO " + fqn(t1) + " (id, pval) VALUES (?, ?)", row.id, row.pval);
            else
                execute("INSERT INTO " + fqn(t1) + " (id, ref, pval) VALUES (?, ?, ?)", row.id, row.ref, row.pval);
        }

        List<BuildRow> build = new ArrayList<>(buildCount);
        for (int sub = 0; sub < buildCount; sub++)
        {
            BuildRow row = new BuildRow(rnd.nextInt(keyDomain), sub, "b" + sub);
            build.add(row);
            execute("INSERT INTO " + fqn(t2) + " (bid, sub, bval) VALUES (?, ?, ?)", row.bid, row.sub, row.bval);
        }

        return oracleJoin(probe, build);
    }

    /**
     * The oracle: an independent hash join.  It buckets the build rows by bid, then for each probe row
     * with a non-null ref it emits one output row per matching build row.  The output column order
     * mirrors the CQL result: probe (id, ref, pval) then build (bid, sub, bval).
     */
    private static List<Object[]> oracleJoin(List<ProbeRow> probe, List<BuildRow> build)
    {
        Map<Integer, List<BuildRow>> byKey = new HashMap<>();
        for (BuildRow b : build)
            byKey.computeIfAbsent(b.bid, k -> new ArrayList<>()).add(b);

        List<Object[]> out = new ArrayList<>();
        for (ProbeRow p : probe)
        {
            if (p.ref == null)
                continue; // INNER join drops a null join key
            List<BuildRow> matches = byKey.get(p.ref);
            if (matches == null)
                continue;
            for (BuildRow b : matches)
                out.add(new Object[]{ p.id, p.ref, p.pval, b.bid, b.sub, b.bval });
        }
        return out;
    }

    private void createProbeAndBuildTables()
    {
        // Generated table names avoid collisions across the seed loop and across tests in this class.
        t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        t2 = createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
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
