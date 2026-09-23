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

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED;
import static org.junit.Assert.assertEquals;

/**
 * Arena-vs-on-heap parity test for the broadcast hash JOIN.
 *
 * <p>Runs the same JOIN query twice over a random corpus: once with the arena path (flag ON) and
 * once with the on-heap path (flag OFF), and asserts the two {@code ResultSet}s are IDENTICAL as an
 * order-insensitive multiset of canonical row strings.  A mismatch means the arena path diverges from
 * the on-heap reference.</p>
 *
 * <p>Covers: primitive key (int, bigint) AND general key (text, blob); multi-row build keys (fan-out);
 * null keys on both sides; probe key not selected (synthetic key).</p>
 */
public class ArenaJoinParityTest extends CQLTester
{
    @Before
    public void enableJoin()
    {
        CQL_JOIN_ENABLED.setBoolean(true);
    }

    @After
    public void reset()
    {
        CQL_JOIN_ENABLED.reset();
        CASSANDRA_CQL_ARENA_JOIN_ENABLED.reset();
    }

    /**
     * Primitive key parity: int join key.  Run the same join with arena OFF and arena ON, assert
     * byte-identical results.
     */
    @Test
    public void testPrimitiveKeyIntParity() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(100);
        seedTables(t1, t2, rng, 50, 40, 15, 0.15);

        String query = joinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("Primitive key int: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("Primitive key int: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * Primitive key parity: bigint join key.
     */
    @Test
    public void testPrimitiveKeyBigintParity() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref bigint, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid bigint, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(200);
        seedTablesLong(t1, t2, rng, 50, 40, 15, 0.15);

        String query = joinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("Primitive key bigint: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("Primitive key bigint: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * General key parity: text join key.
     */
    @Test
    public void testGeneralKeyTextParity() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref text, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid text, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(300);
        seedTablesText(t1, t2, rng, 50, 40, 15, 0.15);

        String query = joinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("General key text: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("General key text: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * General key parity: blob join key.
     */
    @Test
    public void testGeneralKeyBlobParity() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref blob, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid blob, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(400);
        seedTablesBlob(t1, t2, rng, 50, 40, 15, 0.15);

        String query = joinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("General key blob: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("General key blob: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * Multi-row build keys: repeated build-side keys, so a single probe key matches multiple build
     * rows (fan-out).
     */
    @Test
    public void testMultiRowBuildKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(500);
        // Small key domain (5) with many build rows (40) forces repeated build keys.
        seedTables(t1, t2, rng, 30, 40, 5, 0.10);

        String query = joinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("Multi-row build keys: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("Multi-row build keys: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * Null keys: both probe and build sides have null join keys, which are dropped (INNER JOIN).
     */
    @Test
    public void testNullKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(600);
        // High null rate (0.30) exercises null-key dropping on both sides.
        seedTables(t1, t2, rng, 50, 40, 15, 0.30);

        String query = joinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("Null keys: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("Null keys: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * Synthetic probe key: the probe key is not selected, so it rides the probe row as a trailing
     * non-serialized column and is sliced off before concatenation.
     */
    @Test
    public void testSyntheticProbeKey() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        String t1 = currentTable();
        createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
        String t2 = currentTable();

        Random rng = new Random(700);
        seedTables(t1, t2, rng, 50, 40, 15, 0.15);

        // Do NOT select ref, so it is synthetic.
        String query = syntheticJoinQuery(t1, t2);

        List<String> onHeapRows = executeToCanonical(query, false);
        List<String> arenaRows = executeToCanonical(query, true);

        assertEquals("Synthetic probe key: arena vs on-heap row count", onHeapRows.size(), arenaRows.size());
        Collections.sort(onHeapRows);
        Collections.sort(arenaRows);
        assertEquals("Synthetic probe key: arena vs on-heap multiset", onHeapRows, arenaRows);
    }

    /**
     * Shrinking-reuse churn: run a LARGE build-side arena join, then a MUCH SMALLER one that reuses
     * the same released scratch window.  Assert both match the on-heap reference.  This ties the
     * byte-exact poison-reuse gate to observable JOIN output: if the large tenant's bytes leaked into
     * the small tenant's reused window, the small join would return corrupt rows.
     */
    @Test
    public void testShrinkingReuseChurn() throws Throwable
    {
        // Large join: many wide build rows.
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        String big1 = currentTable();
        createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
        String big2 = currentTable();
        Random big = new Random(900);
        seedTables(big1, big2, big, 400, 600, 120, 0.10);
        String bigQuery = joinQuery(big1, big2);

        List<String> bigOnHeap = executeToCanonical(bigQuery, false);
        List<String> bigArena = executeToCanonical(bigQuery, true);
        assertEquals("Large join: arena vs on-heap row count", bigOnHeap.size(), bigArena.size());
        Collections.sort(bigOnHeap);
        Collections.sort(bigArena);
        assertEquals("Large join: arena vs on-heap multiset", bigOnHeap, bigArena);

        // Small join: a handful of narrow rows, reusing the window the large join released.
        createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        String small1 = currentTable();
        createTable("CREATE TABLE %s (bid int, sub int, bval text, PRIMARY KEY (bid, sub))");
        String small2 = currentTable();
        Random small = new Random(901);
        seedTables(small1, small2, small, 6, 5, 4, 0.0);
        String smallQuery = joinQuery(small1, small2);

        List<String> smallOnHeap = executeToCanonical(smallQuery, false);
        List<String> smallArena = executeToCanonical(smallQuery, true);
        assertEquals("Small join after reuse: arena vs on-heap row count", smallOnHeap.size(), smallArena.size());
        Collections.sort(smallOnHeap);
        Collections.sort(smallArena);
        assertEquals("Small join after reuse: arena vs on-heap multiset", smallOnHeap, smallArena);
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * The standard join query.  The join grammar requires bare probe column names in the SELECT list;
     * the build table's columns append from its SELECT *.  The ON clause references each side by the
     * simple table name, not an alias.
     */
    private String joinQuery(String t1, String t2)
    {
        return "SELECT id, ref, pval FROM " + keyspace() + '.' + t1 + " JOIN " + keyspace() + '.' + t2
               + " ON " + t1 + ".ref = " + t2 + ".bid";
    }

    /**
     * The synthetic-key variant: the probe key {@code ref} is not selected, so it is a synthetic join
     * key that rides the probe row and is dropped before the output.
     */
    private String syntheticJoinQuery(String t1, String t2)
    {
        return "SELECT id, pval FROM " + keyspace() + '.' + t1 + " JOIN " + keyspace() + '.' + t2
               + " ON " + t1 + ".ref = " + t2 + ".bid";
    }

    /**
     * Execute the query with the arena flag set to {@code useArena}, collect all rows into canonical
     * strings (one per row), and return the list.
     */
    private List<String> executeToCanonical(String query, boolean useArena) throws Throwable
    {
        CASSANDRA_CQL_ARENA_JOIN_ENABLED.setBoolean(useArena);
        List<String> rows = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(query))
        {
            StringBuilder sb = new StringBuilder();
            boolean first = true;
            for (org.apache.cassandra.cql3.ColumnSpecification col : r.getColumns())
            {
                if (!first)
                    sb.append('|');
                first = false;
                java.nio.ByteBuffer bytes = r.getBytes(col.name.toString());
                sb.append(bytes == null ? "NULL" : col.type.getString(bytes));
            }
            rows.add(sb.toString());
        }
        return rows;
    }

    /**
     * Seed probe table {@code t1(id int PK, ref int, pval text)} and build table
     * {@code t2(bid int, sub int, bval text, PK (bid, sub))} with reproducible random data.
     * Only the probe key (ref) can be null, since bid is part of the build table's primary key.
     */
    private void seedTables(String t1, String t2, Random rng, int probeCount, int buildCount, int keyDomain, double nullRate) throws Throwable
    {
        for (int i = 0; i < probeCount; i++)
        {
            Integer ref = (rng.nextDouble() < nullRate) ? null : rng.nextInt(keyDomain);
            execute(qualify(t1, "INSERT INTO %s (id, ref, pval) VALUES (?, ?, ?)"), i, ref, "p" + i);
        }
        for (int i = 0; i < buildCount; i++)
        {
            int bid = rng.nextInt(keyDomain);
            execute(qualify(t2, "INSERT INTO %s (bid, sub, bval) VALUES (?, ?, ?)"), bid, i, "b" + i);
        }
    }

    private String qualify(String table, String query)
    {
        return String.format(query, keyspace() + '.' + table);
    }

    /**
     * Seed with bigint keys.
     */
    private void seedTablesLong(String t1, String t2, Random rng, int probeCount, int buildCount, int keyDomain, double nullRate) throws Throwable
    {
        for (int i = 0; i < probeCount; i++)
        {
            Long ref = (rng.nextDouble() < nullRate) ? null : (long) rng.nextInt(keyDomain);
            execute(qualify(t1, "INSERT INTO %s (id, ref, pval) VALUES (?, ?, ?)"), i, ref, "p" + i);
        }
        for (int i = 0; i < buildCount; i++)
        {
            long bid = (long) rng.nextInt(keyDomain);
            execute(qualify(t2, "INSERT INTO %s (bid, sub, bval) VALUES (?, ?, ?)"), bid, i, "b" + i);
        }
    }

    /**
     * Seed with text keys.
     */
    private void seedTablesText(String t1, String t2, Random rng, int probeCount, int buildCount, int keyDomain, double nullRate) throws Throwable
    {
        for (int i = 0; i < probeCount; i++)
        {
            String ref = (rng.nextDouble() < nullRate) ? null : "key" + rng.nextInt(keyDomain);
            execute(qualify(t1, "INSERT INTO %s (id, ref, pval) VALUES (?, ?, ?)"), i, ref, "p" + i);
        }
        for (int i = 0; i < buildCount; i++)
        {
            String bid = "key" + rng.nextInt(keyDomain);
            execute(qualify(t2, "INSERT INTO %s (bid, sub, bval) VALUES (?, ?, ?)"), bid, i, "b" + i);
        }
    }

    /**
     * Seed with blob keys.
     */
    private void seedTablesBlob(String t1, String t2, Random rng, int probeCount, int buildCount, int keyDomain, double nullRate) throws Throwable
    {
        for (int i = 0; i < probeCount; i++)
        {
            java.nio.ByteBuffer ref = (rng.nextDouble() < nullRate) ? null : java.nio.ByteBuffer.wrap(("key" + rng.nextInt(keyDomain)).getBytes());
            execute(qualify(t1, "INSERT INTO %s (id, ref, pval) VALUES (?, ?, ?)"), i, ref, "p" + i);
        }
        for (int i = 0; i < buildCount; i++)
        {
            java.nio.ByteBuffer bid = java.nio.ByteBuffer.wrap(("key" + rng.nextInt(keyDomain)).getBytes());
            execute(qualify(t2, "INSERT INTO %s (bid, sub, bval) VALUES (?, ?, ?)"), bid, i, "b" + i);
        }
    }
}
