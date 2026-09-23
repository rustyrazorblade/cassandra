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
import java.util.Collections;
import java.util.List;
import java.util.Random;

import org.apache.cassandra.distributed.test.Cursor2iSchemaGenerator.GeneratedSchema;

/**
 * Random data generator at scale for the cursor 2i SQLite query differential (CASSANDRA-21706).
 * Step 3 built the INSERT load; step 5 added the UPDATE and DELETE mutation tail.
 *
 * <p>This is the data-generator seam named in plans/cursor-2i-differential-expansion.md.  One place builds
 * the random rows for a {@link GeneratedSchema}.  The schema generator (step 2) owns the DDL and where the
 * indexed column sits; this class owns how many rows to load and what value each row holds; the query
 * generator (step 4, {@link Cursor2iQueryGenerator}) owns the reads.  The {@link #classCount} and
 * {@link #classToken} helpers are shared, so the query generator names the same value classes.</p>
 *
 * <h2>Value classes, not raw values</h2>
 *
 * <p>The indexed column draws from a bounded value domain: the type's {@code values} list, capped at the
 * requested count.  Each distinct value is a value class.  The generator assigns a class to each row at
 * random.  Because the domain is bounded, many rows share a class, so an EQ read returns a set, not a
 * single row.</p>
 *
 * <p>The Cassandra side stores the real typed literal for the row's class.  The SQLite side stores the
 * class token ({@code label:<k>}), a quote-free string.  Two rows compare equal in SQLite exactly when
 * they hold the same class token, which is exactly when they hold the same Cassandra value (the generator
 * never emits two literals that Cassandra treats as equal).  So the SQLite EQ on a token and the Cassandra
 * EQ on the class literal must return the same identity set.  If the cursor 2i read drops a row, indexes
 * it wrong, or returns an extra row, the two identity sets diverge and the test fails.  This defers the
 * per-type canonical value form (blob hex, inet, temporal ISO) to step 4, which projects real column
 * values; step 3 compares only the int identity set, so it needs no canonical value form.</p>
 *
 * <h2>Row identity</h2>
 *
 * <p>The generator projects the schema's identity columns, all int, and never the indexed value.  Once an
 * EQ pins the indexed column to one value, the identity columns are unique among the matched rows in every
 * shape:</p>
 * <ul>
 *   <li>REGULAR and CLUSTERING: one row per (partition, class), so {@code id} is unique per class.</li>
 *   <li>STATIC and PARTITION_KEY_COMPONENT: the class pins the partition set, so {@code (id, c)} is
 *       unique among the matched rows.</li>
 * </ul>
 *
 * <h2>Write order and timestamps</h2>
 *
 * <p>The generator emits the INSERT load, then a bounded tail of UPDATE and DELETE mutations, all in
 * program order.  The harness runs them with default (server) timestamps.  The coordinator's monotonic
 * timestamp generator gives each statement a strictly increasing timestamp, so a later mutation always
 * wins over an earlier write.  Cassandra last-write-wins then collapses to program order, which is what
 * SQLite does.  The INSERT load never overwrites a primary key, so the two engines hold the same rows
 * before the mutation tail, and the mutation tail keeps them in step.</p>
 *
 * <h2>Mutation forms</h2>
 *
 * <p>The tail exercises axis 4: a cell delete, a row delete, a range delete, a partition delete, and an
 * update, in the forms each schema shape allows.  Each mutation is expressed for both engines; a static
 * cell delete or update maps to a whole-partition class change on the oracle, because a static column has
 * one value per partition.</p>
 */
public final class Cursor2iDataGenerator
{
    /** The plan's row-count default for a burn or days-long run.  The gated test passes a small count. */
    public static final int DEFAULT_ROW_COUNT = 10_000_000;

    /** The largest number of clustering rows a STATIC or partition-key-component partition holds. */
    private static final int MAX_ROWS_PER_PARTITION = 3;

    private Cursor2iDataGenerator()
    {
    }

    /** The number of value classes a run draws from: the requested count, capped at the type's domain. */
    public static int classCount(GeneratedSchema schema, int distinctValues)
    {
        return Math.min(distinctValues, schema.type.values.size());
    }

    /** The SQLite token for value class k: a quote-free string the oracle stores in place of the value. */
    public static String classToken(GeneratedSchema schema, int k)
    {
        return schema.type.label + ':' + k;
    }

    /** The number of leading partitions the mutation tail targets.  The load is far larger, so they exist. */
    private static final int MUTATION_TARGET_PARTITIONS = 5;

    /** Everything the harness loads for one schema at scale: the write program and the SQLite mirror. */
    public static final class GeneratedData
    {
        public final List<String> cassandraInserts;
        public final String createTableSqlite;
        public final String insertSqlite;
        public final List<Object[]> sqliteRows;
        // The mutation tail (step 5): UPDATE and DELETE statements the harness runs AFTER the inserts, in
        // program order, on both engines.  cassandraMutations[i] and sqliteMutations[i] are the same
        // logical change for the two engines.  The coordinator's monotonic timestamp generator gives each
        // statement a strictly increasing timestamp, so a later mutation always wins, matching SQLite's
        // program order.
        public final List<String> cassandraMutations;
        public final List<String> sqliteMutations;
        public final List<String> identityColumns;

        GeneratedData(List<String> cassandraInserts, String createTableSqlite, String insertSqlite,
                      List<Object[]> sqliteRows, List<String> cassandraMutations, List<String> sqliteMutations,
                      List<String> identityColumns)
        {
            this.cassandraInserts = cassandraInserts;
            this.createTableSqlite = createTableSqlite;
            this.insertSqlite = insertSqlite;
            this.sqliteRows = sqliteRows;
            this.cassandraMutations = cassandraMutations;
            this.sqliteMutations = sqliteMutations;
            this.identityColumns = identityColumns;
        }
    }

    /**
     * Builds the random write program for one schema: the random INSERT load, then a bounded tail of
     * UPDATE and DELETE mutations (cell, row, range, and partition forms) in program order.  The query
     * generator ({@link Cursor2iQueryGenerator}) owns the reads.
     *
     * @param schema         the generated schema, from {@link Cursor2iSchemaGenerator}
     * @param targetRows     the number of rows to load, at least
     * @param distinctValues the number of value classes to draw from, capped at the type's domain size
     * @param seed           the seed for the assignment, so a run is deterministic and a bug is a pinned seed
     */
    public static GeneratedData generate(GeneratedSchema schema, int targetRows, int distinctValues, long seed)
    {
        Random rnd = new Random(seed);
        List<String> literals = schema.type.values;
        int classes = classCount(schema, distinctValues);
        String q = schema.qualifiedTable;
        String t = schema.table;
        // Axis 5 (step 6): extra regular columns widen the Cassandra row.  They are never indexed and never
        // projected, so the oracle ignores them; the read path must skip over their cells and still return
        // the same identity set.  Every insert writes the row's id into each extra column.
        int extraCols = schema.storage.extraColumns;
        String extraNames = Cursor2iSchemaGenerator.extraColumnList(extraCols);

        List<String> inserts = new ArrayList<>();
        List<Object[]> sqliteRows = new ArrayList<>();
        List<String> cassandraMutations = new ArrayList<>();
        List<String> sqliteMutations = new ArrayList<>();
        String createTableSqlite;
        String insertSqlite;

        switch (schema.target)
        {
            case REGULAR:
            {
                // One row per partition.  id is the whole primary key, so id is unique per class.
                createTableSqlite = "CREATE TABLE " + t + " (id INTEGER, cls TEXT, PRIMARY KEY (id, cls))";
                insertSqlite = "INSERT INTO " + t + " (id, cls) VALUES (?, ?)";
                int[] firstK = new int[Math.min(MUTATION_TARGET_PARTITIONS, targetRows)];
                for (int id = 0; id < targetRows; id++)
                {
                    int k = rnd.nextInt(classes);
                    if (id < firstK.length)
                        firstK[id] = k;
                    inserts.add("INSERT INTO " + q + " (id, idx" + extraNames + ") VALUES (" + id + ", "
                                + literals.get(k) + Cursor2iSchemaGenerator.extraColumnValues(extraCols, id) + ')');
                    sqliteRows.add(new Object[]{ id, classToken(schema, k) });
                }
                // Cell delete on id 0: the row keeps its primary-key liveness, but the indexed cell goes
                // away, so it leaves the index.  The oracle nulls the class.
                if (firstK.length >= 1)
                {
                    cassandraMutations.add("DELETE idx FROM " + q + " WHERE id = 0");
                    sqliteMutations.add("UPDATE " + t + " SET cls = NULL WHERE id = 0");
                }
                // Row delete on id 1: the whole row goes away.
                if (firstK.length >= 2)
                {
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 1");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 1");
                }
                // Update on id 2: the indexed value moves to a different class, so the row moves in the index.
                if (firstK.length >= 3)
                {
                    int nk = (firstK[2] + 1) % classes;
                    cassandraMutations.add("UPDATE " + q + " SET idx = " + literals.get(nk) + " WHERE id = 2");
                    sqliteMutations.add("UPDATE " + t + " SET cls = '" + classToken(schema, nk) + "' WHERE id = 2");
                }
                break;
            }

            case CLUSTERING:
            {
                // idx is the clustering column.  A partition packs a random subset of distinct classes, so
                // it holds several clustering rows; (id, class) is unique, so id is unique per class.
                createTableSqlite = "CREATE TABLE " + t + " (id INTEGER, cls TEXT, PRIMARY KEY (id, cls))";
                insertSqlite = "INSERT INTO " + t + " (id, cls) VALUES (?, ?)";
                int id1Class = -1;
                int id = 0;
                while (sqliteRows.size() < targetRows)
                {
                    List<Integer> subset = randomClassSubset(rnd, classes);
                    if (id == 1)
                        id1Class = subset.get(0);
                    for (int k : subset)
                    {
                        inserts.add("INSERT INTO " + q + " (id, idx" + extraNames + ") VALUES (" + id + ", "
                                    + literals.get(k) + Cursor2iSchemaGenerator.extraColumnValues(extraCols, id) + ')');
                        sqliteRows.add(new Object[]{ id, classToken(schema, k) });
                    }
                    id++;
                }
                // Partition delete on id 0: every clustering row of the partition goes away.
                if (id >= 1)
                {
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 0");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 0");
                }
                // Row delete on (id 1, one class): idx is the clustering column, so a full key deletes one row.
                if (id >= 2 && id1Class >= 0)
                {
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 1 AND idx = " + literals.get(id1Class));
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 1 AND cls = '" + classToken(schema, id1Class) + '\'');
                }
                break;
            }

            case STATIC:
            {
                // The static idx is one value per partition.  Each partition holds several clustering rows
                // (distinct c) that share the partition's class.  (id, c) is the row identity.
                createTableSqlite = "CREATE TABLE " + t + " (id INTEGER, c INTEGER, cls TEXT, PRIMARY KEY (id, c))";
                insertSqlite = "INSERT INTO " + t + " (id, c, cls) VALUES (?, ?, ?)";
                List<int[]> parts = new ArrayList<>(); // {id, k, rows} for the leading partitions
                int id = 0;
                while (sqliteRows.size() < targetRows)
                {
                    int k = rnd.nextInt(classes);
                    int rows = 1 + rnd.nextInt(MAX_ROWS_PER_PARTITION);
                    for (int c = 0; c < rows; c++)
                    {
                        inserts.add("INSERT INTO " + q + " (id, c, idx" + extraNames + ") VALUES (" + id + ", " + c + ", "
                                    + literals.get(k) + Cursor2iSchemaGenerator.extraColumnValues(extraCols, id) + ')');
                        sqliteRows.add(new Object[]{ id, c, classToken(schema, k) });
                    }
                    if (parts.size() < MUTATION_TARGET_PARTITIONS)
                        parts.add(new int[]{ id, k, rows });
                    id++;
                }
                // Static cell delete on partition 0: the static value goes away for the whole partition; the
                // clustering rows stay, but they leave the index.  The oracle nulls the class on every row.
                if (parts.size() >= 1)
                {
                    cassandraMutations.add("DELETE idx FROM " + q + " WHERE id = 0");
                    sqliteMutations.add("UPDATE " + t + " SET cls = NULL WHERE id = 0");
                }
                // Static update on partition 1: the whole partition moves to a different class in the index.
                if (parts.size() >= 2)
                {
                    int nk = (parts.get(1)[1] + 1) % classes;
                    cassandraMutations.add("UPDATE " + q + " SET idx = " + literals.get(nk) + " WHERE id = 1");
                    sqliteMutations.add("UPDATE " + t + " SET cls = '" + classToken(schema, nk) + "' WHERE id = 1");
                }
                // Row delete on partition 2, clustering c = 0.  Only when a clustering row survives (the
                // partition has at least two rows).  If the row delete emptied the partition's clustering
                // rows, the static value would survive and Cassandra would return a static-only synthetic
                // row (id, null); the oracle stores the class per clustering row, so it cannot model that
                // null-clustering row.  Leaving a survivor keeps the two engines comparable.  The
                // synthetic-static-row read is a real path; it wants its own targeted test, not this random
                // tail (a follow-up coverage gap).
                if (parts.size() >= 3 && parts.get(2)[2] >= 2)
                {
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 2 AND c = 0");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 2 AND c = 0");
                }
                // Range delete on partition 3, clustering c >= 1.
                if (parts.size() >= 4)
                {
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 3 AND c >= 1");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 3 AND c >= 1");
                }
                // Partition delete on partition 4: every row and the static value go away.
                if (parts.size() >= 5)
                {
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 4");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 4");
                }
                break;
            }

            case PARTITION_KEY_COMPONENT:
            {
                // part is a partition-key component.  Each partition is (id, part-class) and holds several
                // clustering rows (distinct c).  An EQ on part pins the class, so (id, c) is the identity.
                createTableSqlite = "CREATE TABLE " + t + " (id INTEGER, cls TEXT, c INTEGER, PRIMARY KEY (id, cls, c))";
                insertSqlite = "INSERT INTO " + t + " (id, cls, c) VALUES (?, ?, ?)";
                List<int[]> parts = new ArrayList<>(); // {id, k, rows} for the leading partitions
                int id = 0;
                while (sqliteRows.size() < targetRows)
                {
                    int k = rnd.nextInt(classes);
                    int rows = 1 + rnd.nextInt(MAX_ROWS_PER_PARTITION);
                    for (int c = 0; c < rows; c++)
                    {
                        inserts.add("INSERT INTO " + q + " (id, part, c" + extraNames + ") VALUES (" + id + ", "
                                    + literals.get(k) + ", " + c + Cursor2iSchemaGenerator.extraColumnValues(extraCols, id) + ')');
                        sqliteRows.add(new Object[]{ id, classToken(schema, k), c });
                    }
                    if (parts.size() < MUTATION_TARGET_PARTITIONS)
                        parts.add(new int[]{ id, k, rows });
                    id++;
                }
                // Row delete on partition 0, clustering c = 0.  part completes the partition key.
                if (parts.size() >= 1)
                {
                    int k = parts.get(0)[1];
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 0 AND part = " + literals.get(k) + " AND c = 0");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 0 AND cls = '" + classToken(schema, k) + "' AND c = 0");
                }
                // Range delete on partition 1, clustering c >= 1.
                if (parts.size() >= 2)
                {
                    int k = parts.get(1)[1];
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 1 AND part = " + literals.get(k) + " AND c >= 1");
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 1 AND cls = '" + classToken(schema, k) + "' AND c >= 1");
                }
                // Partition delete on partition 2: every row of the partition goes away.
                if (parts.size() >= 3)
                {
                    int k = parts.get(2)[1];
                    cassandraMutations.add("DELETE FROM " + q + " WHERE id = 2 AND part = " + literals.get(k));
                    sqliteMutations.add("DELETE FROM " + t + " WHERE id = 2 AND cls = '" + classToken(schema, k) + '\'');
                }
                break;
            }

            default:
                throw new AssertionError("unhandled target " + schema.target);
        }

        return new GeneratedData(inserts, createTableSqlite, insertSqlite, sqliteRows,
                                 cassandraMutations, sqliteMutations, schema.identityColumns);
    }

    /** A random non-empty subset of the class indices 0..classes-1, in random order. */
    private static List<Integer> randomClassSubset(Random rnd, int classes)
    {
        List<Integer> all = new ArrayList<>(classes);
        for (int k = 0; k < classes; k++)
            all.add(k);
        Collections.shuffle(all, rnd);
        int take = 1 + rnd.nextInt(classes);
        return all.subList(0, take);
    }
}
