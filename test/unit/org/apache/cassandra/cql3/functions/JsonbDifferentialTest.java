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
package org.apache.cassandra.cql3.functions;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.cql3.oracle.SqliteOracle.Col;

import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for the jsonb scalar functions, with SQLite's json1 extension as the reference
 * engine.  The same JSON document goes into a Cassandra jsonb column and into a SQLite text column.
 *
 * <p>The test covers only the two functions whose semantics match json1 exactly:</p>
 * <ul>
 *   <li>{@code jsonb_get_text(data, key)} follows Postgres {@code ->>}: it returns the unquoted string
 *       value, matching SQLite {@code json_extract(doc, '$.key')}.  A missing key yields NULL in both.</li>
 *   <li>{@code jsonb_array_length(data)} matches SQLite {@code json_array_length(doc)}.</li>
 * </ul>
 *
 * <p>The test deliberately avoids {@code jsonb_type} (the type names differ from json1) and numeric
 * extraction (JSON number formatting can differ).  The extracted strings use ASCII letters only, so
 * JSON escaping never diverges between the two engines.</p>
 *
 * <p>A configurable burn (default 100K, {@code cassandra.test.jsonb_burn_rows}) proves the function
 * path is correct at scale.</p>
 */
public class JsonbDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_JSONB_BURN_ROWS.getInt();

    // The generated Cassandra table name for the current run.
    private String t;

    // --- jsonb_get_text (Postgres ->>) --------------------------------------------------------------

    /**
     * Over several seeds, stores an object with a string "name" field (sometimes absent) into both
     * engines and asserts jsonb_get_text matches SQLite json_extract, ignoring row order.
     */
    @Test
    public void testGetTextAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            List<Object[]> expected = seedNames(seed, 60);
            assertRowsIgnoringOrder(execute(getTextQuery()), expected.toArray(new Object[0][]));
        }
    }

    /**
     * Extracts the string field from {@link #BURN_ROWS} documents and compares to SQLite as a multiset
     * of canonical row strings.
     */
    @Test
    public void testGetTextBurn() throws Throwable
    {
        List<Object[]> expected = seedNames(20260922L, BURN_ROWS);

        Map<String, Integer> expectedMultiset = new HashMap<>();
        for (Object[] r : expected)
            expectedMultiset.merge(canonical(r), 1, Integer::sum);

        Map<String, Integer> actualMultiset = new HashMap<>();
        int actualCount = 0;
        for (UntypedResultSet.Row r : execute(getTextQuery()))
        {
            Object[] row = { r.getInt("pk"), r.has("n") ? r.getString("n") : null };
            actualMultiset.merge(canonical(row), 1, Integer::sum);
            actualCount++;
        }

        assertEquals("extracted row count", expected.size(), actualCount);
        assertEquals("extracted row multiset", expectedMultiset, actualMultiset);

        // Re-run the query so a profiler samples the jsonb function path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(getTextQuery());
    }

    // --- jsonb_array_length -------------------------------------------------------------------------

    /**
     * Over several seeds, stores a top-level JSON array of random length into both engines and asserts
     * jsonb_array_length matches SQLite json_array_length, ignoring row order.
     */
    @Test
    public void testArrayLengthAcrossManySeeds() throws Throwable
    {
        for (long seed = 1; seed <= 20; seed++)
        {
            List<Object[]> expected = seedArrays(seed, 60);
            assertRowsIgnoringOrder(execute(arrayLengthQuery()), expected.toArray(new Object[0][]));
        }
    }

    // --- Helpers -----------------------------------------------------------------------------------

    /**
     * Creates a table and seeds n rows into both Cassandra and a fresh SQLite oracle.  Each document is
     * an object whose "name" field is a random ASCII string, absent about one row in ten.  Returns the
     * expected (pk, extracted-name) rows that SQLite computes.
     */
    private List<Object[]> seedNames(long seed, int n) throws Throwable
    {
        t = createTable("CREATE TABLE %s (pk int PRIMARY KEY, data jsonb)");

        Random rnd = new Random(seed);
        List<Object[]> docs = new ArrayList<>(n);
        for (int pk = 0; pk < n; pk++)
        {
            String json = rnd.nextInt(10) == 0 ? "{}" : "{\"name\":\"" + randomWord(rnd) + "\"}";
            docs.add(new Object[]{ pk, json });
        }

        for (Object[] d : docs)
            execute("INSERT INTO " + fqn(t) + " (pk, data) VALUES (?, jsonb_from_text(?))", d[0], d[1]);

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t (pk INTEGER PRIMARY KEY, doc TEXT)");
            oracle.insert("INSERT INTO t (pk, doc) VALUES (?, ?)", docs);
            return oracle.query("SELECT pk, json_extract(doc, '$.name') FROM t", Col.INT, Col.TEXT);
        }
    }

    /**
     * Creates a table and seeds n rows whose document is a top-level JSON array of random length 0..5,
     * into both engines.  Returns the expected (pk, length) rows that SQLite computes.
     */
    private List<Object[]> seedArrays(long seed, int n) throws Throwable
    {
        t = createTable("CREATE TABLE %s (pk int PRIMARY KEY, data jsonb)");

        Random rnd = new Random(seed);
        List<Object[]> docs = new ArrayList<>(n);
        for (int pk = 0; pk < n; pk++)
        {
            int len = rnd.nextInt(6);
            StringBuilder json = new StringBuilder("[");
            for (int i = 0; i < len; i++)
            {
                if (i > 0)
                    json.append(',');
                json.append(rnd.nextInt(1000));
            }
            json.append(']');
            docs.add(new Object[]{ pk, json.toString() });
        }

        for (Object[] d : docs)
            execute("INSERT INTO " + fqn(t) + " (pk, data) VALUES (?, jsonb_from_text(?))", d[0], d[1]);

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t (pk INTEGER PRIMARY KEY, doc TEXT)");
            oracle.insert("INSERT INTO t (pk, doc) VALUES (?, ?)", docs);
            return oracle.query("SELECT pk, json_array_length(doc) FROM t", Col.INT, Col.INT);
        }
    }

    private static String randomWord(Random rnd)
    {
        int len = 1 + rnd.nextInt(8);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++)
            sb.append((char) ('a' + rnd.nextInt(26)));
        return sb.toString();
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private String getTextQuery()
    {
        return "SELECT pk, jsonb_get_text(data, 'name') AS n FROM " + fqn(t);
    }

    private String arrayLengthQuery()
    {
        return "SELECT pk, jsonb_array_length(data) AS len FROM " + fqn(t);
    }

    private static String canonical(Object[] row)
    {
        StringBuilder sb = new StringBuilder();
        for (Object o : row)
            sb.append(o).append('|');
        return sb.toString();
    }
}
