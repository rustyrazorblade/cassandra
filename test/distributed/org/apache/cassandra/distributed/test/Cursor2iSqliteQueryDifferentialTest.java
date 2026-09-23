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

package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.Cursor2iSchemaGenerator.GeneratedSchema;

import static org.junit.Assert.assertEquals;

/**
 * Layer B query-result differential for legacy-2i reads through the cursor path.
 *
 * <p>This is an in-JVM dtest on {@link Cluster}: it runs real CQL through the real query path, so a
 * legacy-2i read exercises the cursor read path.  It uses SQLite as an independent reference engine and
 * compares query result sets row for row.  It does not read the storage engine directly; the raw-storage
 * cursor-vs-iterator differential (Layer A) is {@code Cursor2iHarryReadDifferentialTest}.</p>
 *
 * <p>The harness applies the same write stream, in the same program order and with default (server)
 * timestamps, to both Cassandra and SQLite.  So Cassandra last-write-wins collapses to program order,
 * which is what SQLite does, and the two result sets converge.  It never compares write timestamps, TTL,
 * or tombstone state; SQLite cannot model those.  See plans/cursor-2i-differential-expansion.md.</p>
 *
 * <p>Step 1 stood up the skeleton: one fixed schema, a handful of INSERTs, one EQ query, a result
 * compare ({@link #eqQueryOnLegacyIndexMatchesSqlite}).  Step 2 adds the schema generator
 * ({@link Cursor2iSchemaGenerator}): {@link #generatedSchemasMatchSqlite} walks the full product of
 * axis 1 (index target) and axis 2 (indexed column type) and runs the same fixed EQ read against each
 * generated schema.  Later steps add the random data and query generators on the same seams.</p>
 */
public class Cursor2iSqliteQueryDifferentialTest extends TestBaseImpl
{
    @Test
    public void eqQueryOnLegacyIndexMatchesSqlite() throws Exception
    {
        // Force the legacy local-table index: test-latest builds SAI by default, and Layer A / this
        // harness both target the legacy-2i cursor path.
        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true"))
                                        .start();
             SqliteOracle oracle = new SqliteOracle())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v text, w int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX tbl_v_idx ON %s.tbl (v) USING 'legacy_local_table'"));

            oracle.ddl("CREATE TABLE tbl (k INTEGER PRIMARY KEY, v TEXT, w INTEGER)");

            // A handful of rows.  Several share v='b' so the EQ query returns more than one row.
            Object[][] rows = {
                { 1, "a", 10 },
                { 2, "b", 20 },
                { 3, "b", 30 },
                { 4, "c", 40 },
                { 5, "b", 50 },
            };

            // Same write stream, same program order, default timestamps, into both databases.
            List<Object[]> oracleRows = new ArrayList<>();
            for (Object[] r : rows)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, w) VALUES (?, ?, ?)"),
                                               ConsistencyLevel.ALL, r[0], r[1], r[2]);
                oracleRows.add(new Object[]{ r[0], r[1], r[2] });
            }
            oracle.insert("INSERT INTO tbl (k, v, w) VALUES (?, ?, ?)", oracleRows);

            // One EQ query on the indexed column.
            Object[][] cassandra = cluster.coordinator(1).execute(withKeyspace("SELECT k, w FROM %s.tbl WHERE v = ?"),
                                                                  ConsistencyLevel.ALL, "b");
            List<Object[]> sqlite = oracle.query("SELECT k, w FROM tbl WHERE v = 'b'",
                                                 SqliteOracle.Col.INT, SqliteOracle.Col.INT);

            assertResultsMatch(cassandra, sqlite);
        }
    }

    /**
     * Step 2: walk the full axis-1 x axis-2 product.  For each generated schema the harness applies the
     * DDL, runs the fixed five-row write program on both engines, runs one EQ read on the indexed target,
     * and compares the returned identity set.  A single failing pair names the schema that broke.
     */
    @Test
    public void generatedSchemasMatchSqlite() throws Exception
    {
        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true"))
                                        .start();
             SqliteOracle oracle = new SqliteOracle())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));

            String keyspace = withKeyspace("%s");
            for (GeneratedSchema schema : Cursor2iSchemaGenerator.generateProduct(keyspace))
                runGeneratedSchema(cluster, oracle, schema);
        }
    }

    private static void runGeneratedSchema(Cluster cluster, SqliteOracle oracle, GeneratedSchema schema)
    {
        if (schema.createTypeCql != null)
            cluster.schemaChange(schema.createTypeCql);
        cluster.schemaChange(schema.createTableCql);
        cluster.schemaChange(schema.createIndexCql);

        for (String insert : schema.insertCql)
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL);

        oracle.ddl(schema.createTableSqlite);
        oracle.insert(schema.insertSqlite, schema.sqliteRows);

        Object[][] cassandra = cluster.coordinator(1).execute(schema.eqQueryCql, ConsistencyLevel.ALL);
        List<Object[]> sqlite = oracle.query(schema.eqQuerySqlite, SqliteOracle.Col.INT);

        List<Integer> left = ids(Arrays.asList(cassandra));
        List<Integer> right = ids(sqlite);
        assertEquals("EQ result mismatch for schema " + schema.describe(), right, left);
    }

    /** Collects the single projected int id from each row into a sorted list; a 2i read has no order. */
    private static List<Integer> ids(List<Object[]> rows)
    {
        List<Integer> out = new ArrayList<>(rows.size());
        for (Object[] row : rows)
            out.add((Integer) row[0]);
        Collections.sort(out);
        return out;
    }

    /**
     * Compares two result sets as multisets.  A 2i EQ read returns rows in the index's own order, which
     * need not match the oracle's, so both sides are rendered to a canonical string form and sorted
     * before compare.  Order is not part of what this query asserts.
     */
    private static void assertResultsMatch(Object[][] cassandra, List<Object[]> sqlite)
    {
        List<String> left = canonical(Arrays.asList(cassandra));
        List<String> right = canonical(sqlite);
        assertEquals("Cassandra and SQLite result sets differ", right, left);
    }

    private static List<String> canonical(List<Object[]> rows)
    {
        List<String> out = new ArrayList<>(rows.size());
        for (Object[] row : rows)
            out.add(Arrays.deepToString(row));
        Collections.sort(out);
        return out;
    }
}
