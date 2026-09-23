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
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.Cursor2iCollectionGenerator.GeneratedCollection;
import org.apache.cassandra.distributed.test.Cursor2iSchemaGenerator.GeneratedSchema;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_CURSOR2I_DISTINCT;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_CURSOR2I_DURATION_SECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_CURSOR2I_ROWS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_CURSOR2I_SEED;
import static org.junit.Assert.assertEquals;

/**
 * Layer B query-result differential for legacy-2i reads through the cursor path.
 *
 * <p>This is an in-JVM dtest on {@link Cluster}: it runs real CQL through the real query path.  Each
 * cluster sets {@code cursor_reads_enabled = true}, so a legacy-2i read exercises the cursor read path;
 * the flag defaults to false, so without it the read would take the iterator path.  It uses SQLite as an
 * independent reference engine and compares query result sets row for row.  It does not read the storage
 * engine directly; the raw-storage cursor-vs-iterator differential (Layer A) is
 * {@code Cursor2iHarryReadDifferentialTest}.</p>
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
 * generated schema.  Step 3 adds the data generator ({@link Cursor2iDataGenerator}): it loads random data
 * at scale into each generated schema.  Step 4 adds the query generator ({@link Cursor2iQueryGenerator}):
 * {@link #generatedSchemasWithRandomDataMatchSqlite} runs every valid read shape (axis 3) against the
 * random data and compares the identity set of each.  Step 6 adds axis 5, the storage options
 * ({@link Cursor2iSchemaGenerator.StorageOptions}): each schema draws a sstable format (BTI or BIG), a
 * compaction strategy, a clustering order, and a row width, and the harness flushes the load and the
 * mutation tail to separate sstables, so the read runs on disk and reconciles across sstable legs.</p>
 *
 * <p>The row count and the value-class count are knobs: the parameters of
 * {@link Cursor2iDataGenerator#generate}.  The gated test passes small constants so it stays fast across
 * the full schema product.  The plan's 10,000,000-row default is the days-long run mode's default, wired
 * in a later step, not this per-commit gate's.</p>
 */
public class Cursor2iSqliteQueryDifferentialTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(Cursor2iSqliteQueryDifferentialTest.class);

    /** The gated row count: small, so the full schema product runs fast.  The long-run count is a knob. */
    private static final int GATED_ROW_COUNT = 100;
    /** The gated value-class count, capped per type at the type's value-domain size. */
    private static final int GATED_DISTINCT_VALUES = 4;
    /** A fixed seed, so the gated run is deterministic and any failure is reproducible. */
    private static final long GATED_SEED = 21706_00003L;
    /** The gated row count for the collection schemas; small, so the collection family runs fast. */
    private static final int COLLECTION_ROW_COUNT = 60;

    // Step 8: the days-long run mode.  The soak test reads its knobs from CassandraRelevantProperties
    // (TEST_CURSOR2I_*).  The isolated harness does not forward a bare -Dcassandra.* to the fork, so pass
    // them through -Dtest.jvm.args; see TESTING.md.
    // The soak row count default.  The plan's target is 10,000,000, but the current data generators
    // materialize every insert and every oracle row into in-memory lists, so a run is bounded by heap,
    // not by design.  100,000 (the burn-test floor) runs within heap.  A true multi-million-row soak
    // needs a streaming generator; that is a separate concern.  See TESTING.md.
    private static final int SOAK_ROW_COUNT = 100_000;
    /** The smoke example row count: tiny, so the default gate run stays fast. */
    private static final int SOAK_SMOKE_ROWS = 20;

    @Test
    public void eqQueryOnLegacyIndexMatchesSqlite() throws Exception
    {
        // Force the legacy local-table index: test-latest builds SAI by default, and Layer A / this
        // harness both target the legacy-2i cursor path.
        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true")
                                                                    .set("cursor_reads_enabled", "true"))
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
                                                                    .set("default_secondary_index_enabled", "true")
                                                                    .set("cursor_reads_enabled", "true"))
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
        selectFormat(cluster, schema);
        if (schema.createTypeCql != null)
            cluster.schemaChange(schema.createTypeCql);
        cluster.schemaChange(schema.createTableCql);
        cluster.schemaChange(schema.createIndexCql);

        for (String insert : schema.insertCql)
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL);

        // Flush so the read runs against an on-disk sstable in this schema's format, not the memtable.
        cluster.get(1).flush(KEYSPACE);

        oracle.ddl(schema.createTableSqlite);
        oracle.insert(schema.insertSqlite, schema.sqliteRows);

        Object[][] cassandra = cluster.coordinator(1).execute(schema.eqQueryCql, ConsistencyLevel.ALL);
        List<Object[]> sqlite = oracle.query(schema.eqQuerySqlite, SqliteOracle.Col.INT);

        List<Integer> left = ids(Arrays.asList(cassandra));
        List<Integer> right = ids(sqlite);
        assertEquals("EQ result mismatch for schema " + schema.describe(), right, left);
    }

    /**
     * Steps 3, 4, and 5: load random data at scale, apply a mutation tail, then run every valid read
     * shape.  For each generated schema the harness applies the DDL and any extra index a shape needs, runs
     * the random INSERT load and then the UPDATE and DELETE tail in program order on both engines, then
     * runs each generated read shape and compares the returned identity set.  The row count and value-class
     * count are knobs; the gated defaults stay small so the full product runs fast.
     */
    @Test
    public void generatedSchemasWithRandomDataMatchSqlite() throws Exception
    {
        int rows = GATED_ROW_COUNT;
        int distinct = GATED_DISTINCT_VALUES;
        long seed = GATED_SEED;

        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true")
                                                                    .set("cursor_reads_enabled", "true"))
                                        .start();
             SqliteOracle oracle = new SqliteOracle())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));

            String keyspace = withKeyspace("%s");
            for (GeneratedSchema schema : Cursor2iSchemaGenerator.generateProduct(keyspace))
                runRandomDataSchema(cluster, oracle, schema, rows, distinct, seed);
        }
    }

    private static void runRandomDataSchema(Cluster cluster, SqliteOracle oracle, GeneratedSchema schema,
                                            int rows, int distinct, long seed)
    {
        selectFormat(cluster, schema);
        if (schema.createTypeCql != null)
            cluster.schemaChange(schema.createTypeCql);
        cluster.schemaChange(schema.createTableCql);
        cluster.schemaChange(schema.createIndexCql);

        Cursor2iDataGenerator.GeneratedData data = Cursor2iDataGenerator.generate(schema, rows, distinct, seed);
        Cursor2iQueryGenerator.GeneratedQueries reads = Cursor2iQueryGenerator.generate(schema, distinct);

        // The second index some read shapes need must exist before the writes, so the writes index into it.
        for (String extraIndex : reads.extraIndexes)
            cluster.schemaChange(extraIndex);

        for (String insert : data.cassandraInserts)
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL);

        // Flush the load to a first sstable in this schema's format.  The mutation tail below then flushes
        // to a second sstable, so the read reconciles data and tombstones across sstables (the cursor
        // multi-leg merge), not just within one memtable.
        cluster.get(1).flush(KEYSPACE);

        oracle.ddl(data.createTableSqlite);
        oracle.insert(data.insertSqlite, data.sqliteRows);

        // The mutation tail (step 5): the same UPDATE and DELETE program, in order, on both engines.
        for (String mutation : data.cassandraMutations)
            cluster.coordinator(1).execute(mutation, ConsistencyLevel.ALL);
        for (String mutation : data.sqliteMutations)
            oracle.ddl(mutation);

        // Flush the mutation tail to a second sstable, so the read merges the two legs.
        cluster.get(1).flush(KEYSPACE);

        int width = data.identityColumns.size();
        SqliteOracle.Col[] cols = new SqliteOracle.Col[width];
        Arrays.fill(cols, SqliteOracle.Col.INT);

        for (Cursor2iQueryGenerator.QueryCase query : reads.queries)
        {
            Object[][] cassandra = cluster.coordinator(1).execute(query.cassandraCql, ConsistencyLevel.ALL);
            List<Object[]> sqlite = oracle.query(query.sqliteCql, cols);
            assertEquals("result mismatch for schema " + schema.describe() + " shape " + query.label + ": " + query.cassandraCql,
                         identities(sqlite, width), identities(Arrays.asList(cassandra), width));
        }
    }

    /**
     * Step 7: the axis-1 collection family.  For each collection target (map keys, map values, map
     * entries, set values, list values) the harness applies the DDL and the legacy index, loads random
     * collections on both engines, flushes, then runs every CONTAINS / CONTAINS KEY / entry read and
     * compares the returned id set.  The oracle models a collection with a child table, one row per
     * element, so a membership read maps to a row filter.
     */
    @Test
    public void generatedCollectionSchemasMatchSqlite() throws Exception
    {
        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true")
                                                                    .set("cursor_reads_enabled", "true"))
                                        .start();
             SqliteOracle oracle = new SqliteOracle())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));

            String keyspace = withKeyspace("%s");
            for (GeneratedCollection coll : Cursor2iCollectionGenerator.generateProduct(keyspace, COLLECTION_ROW_COUNT, GATED_SEED))
                runCollectionSchema(cluster, oracle, coll);
        }
    }

    private static void runCollectionSchema(Cluster cluster, SqliteOracle oracle, GeneratedCollection coll)
    {
        cluster.schemaChange(coll.createTableCql);
        cluster.schemaChange(coll.createIndexCql);

        for (String insert : coll.cassandraInserts)
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL);

        // Flush so the CONTAINS read runs against an on-disk sstable, not the memtable.
        cluster.get(1).flush(KEYSPACE);

        oracle.ddl(coll.createChildTableSqlite);
        oracle.insert(coll.insertChildSqlite, coll.childRows);

        for (Cursor2iCollectionGenerator.QueryCase query : coll.queries)
        {
            Object[][] cassandra = cluster.coordinator(1).execute(query.cassandraCql, ConsistencyLevel.ALL);
            List<Object[]> sqlite = oracle.query(query.sqliteCql, SqliteOracle.Col.INT);
            assertEquals("collection result mismatch for " + coll.describe() + " shape " + query.label + ": " + query.cassandraCql,
                         ids(sqlite), ids(Arrays.asList(cassandra)));
        }
    }

    /**
     * Step 7: the one allowed iterator fallback (plans/cursor-2i-differential-expansion.md).  A collection
     * column dropped and re-added is the single case where the cursor read path falls back to the iterator:
     * upstream cannot give the cursor path parity for a re-added collection, so the read takes the iterator.
     * This is marked, not hidden.  The case is named, and the result must still be correct through the
     * fallback, which this test proves against the oracle.
     */
    @Test
    public void collectionDropAndReaddTakesIteratorFallback() throws Exception
    {
        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true")
                                                                    .set("cursor_reads_enabled", "true"))
                                        .start();
             SqliteOracle oracle = new SqliteOracle())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));

            String keyspace = withKeyspace("%s");
            String table = keyspace + ".coll_dr";
            String index = "coll_dr_idx";

            cluster.schemaChange("CREATE TABLE " + table + " (id int PRIMARY KEY, m map<int, int>)");
            cluster.schemaChange("CREATE INDEX " + index + " ON " + table + " (values(m)) USING 'legacy_local_table'");
            oracle.ddl("CREATE TABLE coll_dr (id INTEGER, v INTEGER)");

            // A throwaway load: this data is dropped with the column below.
            for (int id = 0; id < 5; id++)
                cluster.coordinator(1).execute("INSERT INTO " + table + " (id, m) VALUES (" + id + ", {100: 10, 101: 11})",
                                               ConsistencyLevel.ALL);
            cluster.get(1).flush(KEYSPACE);

            // Drop and re-add the collection column, then rebuild the index.  A column carrying an index
            // cannot be dropped, so the index goes first.  The re-added column keeps the same type.
            cluster.schemaChange("DROP INDEX " + keyspace + '.' + index);
            cluster.schemaChange("ALTER TABLE " + table + " DROP m");
            cluster.schemaChange("ALTER TABLE " + table + " ADD m map<int, int>");
            cluster.schemaChange("CREATE INDEX " + index + " ON " + table + " (values(m)) USING 'legacy_local_table'");

            // The queryable load: fresh collections in the re-added column, mirrored to the oracle.
            int[][] fresh = { { 0, 10, 11 }, { 1, 11, 12 }, { 2, 12, 13 }, { 3, 10, 12 }, { 4, 13, 13 } };
            List<Object[]> childRows = new ArrayList<>();
            for (int[] r : fresh)
            {
                cluster.coordinator(1).execute("INSERT INTO " + table + " (id, m) VALUES (" + r[0] + ", {100: " + r[1] + ", 101: " + r[2] + "})",
                                               ConsistencyLevel.ALL);
                childRows.add(new Object[]{ r[0], r[1] });
                childRows.add(new Object[]{ r[0], r[2] });
            }
            oracle.insert("INSERT INTO coll_dr (id, v) VALUES (?, ?)", childRows);
            cluster.get(1).flush(KEYSPACE);

            // The marked read: the cursor path serves this through the iterator fallback; the id set must
            // still match the oracle.
            for (int v : new int[]{ 10, 11, 12, 13 })
            {
                Object[][] cassandra = cluster.coordinator(1).execute("SELECT id FROM " + table + " WHERE m CONTAINS " + v,
                                                                      ConsistencyLevel.ALL);
                List<Object[]> sqlite = oracle.query("SELECT DISTINCT id FROM coll_dr WHERE v = " + v, SqliteOracle.Col.INT);
                assertEquals("drop-readd collection CONTAINS " + v + " (allowed iterator fallback)",
                             ids(sqlite), ids(Arrays.asList(cassandra)));
            }
        }
    }

    /**
     * Step 8: the days-long run mode.  This is a seeded fuzz loop.  Each example uses a fresh seed, a fresh
     * cluster, and a fresh oracle, and runs the full scalar product and the collection family; the example
     * is torn down before the next, so memory stays bounded across a long run.  The loop runs until the
     * duration budget expires.
     *
     * <p>With no knob set, the budget is zero, so the loop runs exactly one small smoke example; the gate
     * exercises the soak code path on every run without a long wait.  A real soak sets the knobs through
     * {@code -Dtest.jvm.args}; see TESTING.md.  A found bug becomes a pinned seed: the base seed and the
     * failing example's seed are in the failure message and the log.</p>
     */
    @Test
    public void randomizedSoakMatchesSqlite() throws Exception
    {
        long durationSeconds = TEST_CURSOR2I_DURATION_SECONDS.getLong(0L);
        int rows = TEST_CURSOR2I_ROWS.getInt(durationSeconds > 0 ? SOAK_ROW_COUNT : SOAK_SMOKE_ROWS);
        int distinct = TEST_CURSOR2I_DISTINCT.getInt(GATED_DISTINCT_VALUES);
        long baseSeed = TEST_CURSOR2I_SEED.getLong(GATED_SEED);

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(durationSeconds);
        long examples = 0;
        long seed = baseSeed;

        // A do-while runs at least one example, so the zero-budget gate still exercises the loop.
        do
        {
            long exampleSeed = seed++;
            logger.info("cursor2i soak: example {} at seed {} (rows={}, distinct={})", examples, exampleSeed, rows, distinct);
            try
            {
                runSoakExample(exampleSeed, rows, distinct);
            }
            catch (AssertionError e)
            {
                throw new AssertionError("cursor2i soak failed at seed " + exampleSeed
                                         + " (rows=" + rows + ", distinct=" + distinct + ", base seed " + baseSeed + ')', e);
            }
            examples++;
        }
        while (System.nanoTime() < deadline);

        logger.info("cursor2i soak complete: {} example(s), base seed {}, budget {}s", examples, baseSeed, durationSeconds);
    }

    /**
     * Runs one soak example against its own cluster and oracle, so the example tears down cleanly.  The
     * example covers the scalar family (the full axis-1 x axis-2 product with random data and every read
     * shape) and the collection family.
     */
    private void runSoakExample(long seed, int rows, int distinct) throws Exception
    {
        try (Cluster cluster = builder().withNodes(1)
                                        .withConfig(config -> config.set("default_secondary_index", "legacy_local_table")
                                                                    .set("default_secondary_index_enabled", "true")
                                                                    .set("cursor_reads_enabled", "true"))
                                        .start();
             SqliteOracle oracle = new SqliteOracle())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));

            String keyspace = withKeyspace("%s");
            for (GeneratedSchema schema : Cursor2iSchemaGenerator.generateProduct(keyspace))
                runRandomDataSchema(cluster, oracle, schema, rows, distinct, seed);

            int collectionRows = Math.min(rows, COLLECTION_ROW_COUNT);
            for (GeneratedCollection coll : Cursor2iCollectionGenerator.generateProduct(keyspace, collectionRows, seed))
                runCollectionSchema(cluster, oracle, coll);
        }
    }

    /**
     * Sets the sstable format (axis 5) on the node before this schema's writes, so the following flush
     * writes sstables in that format.  The format is a node setting, not a table property, so the harness
     * sets it per schema rather than in the DDL.  It affects only sstables flushed after the call.
     */
    private static void selectFormat(Cluster cluster, GeneratedSchema schema)
    {
        String format = schema.storage.format;
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setSelectedSSTableFormat(format));
    }

    /** Collects the projected int identity columns of each row into a sorted list; a 2i read has no order. */
    private static List<List<Integer>> identities(List<Object[]> rows, int width)
    {
        List<List<Integer>> out = new ArrayList<>(rows.size());
        for (Object[] row : rows)
        {
            List<Integer> identity = new ArrayList<>(width);
            for (int i = 0; i < width; i++)
                identity.add((Integer) row[i]);
            out.add(identity);
        }
        out.sort(IDENTITY_ORDER);
        return out;
    }

    /** Lexicographic order over the int identity columns, so two result sets compare as sorted lists. */
    private static final Comparator<List<Integer>> IDENTITY_ORDER = (a, b) -> {
        for (int i = 0; i < a.size(); i++)
        {
            int cmp = Integer.compare(a.get(i), b.get(i));
            if (cmp != 0)
                return cmp;
        }
        return 0;
    };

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
