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
 * Random data generator at scale for the cursor 2i SQLite query differential (CASSANDRA-21706), step 3.
 *
 * <p>This is the data-generator seam named in plans/cursor-2i-differential-expansion.md.  One place builds
 * the random rows for a {@link GeneratedSchema} and the matching per-class EQ reads.  The schema generator
 * (step 2) owns the DDL and where the indexed column sits; this class owns how many rows to load and what
 * value each row holds.</p>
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
 * <p>The generator emits INSERTs in program order.  The harness runs them with default (server)
 * timestamps.  No write uses an out-of-order timestamp, so Cassandra last-write-wins collapses to program
 * order, which is what SQLite does.  The generator never overwrites a primary key, so the two engines hold
 * the same rows.</p>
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

    /** One EQ read, expressed for both engines.  Cassandra uses the typed literal; SQLite the class token. */
    public static final class QueryCase
    {
        public final String cassandraCql;
        public final String sqliteCql;

        QueryCase(String cassandraCql, String sqliteCql)
        {
            this.cassandraCql = cassandraCql;
            this.sqliteCql = sqliteCql;
        }
    }

    /** Everything the harness runs for one schema at scale: the write program and the per-class reads. */
    public static final class GeneratedData
    {
        public final List<String> cassandraInserts;
        public final String createTableSqlite;
        public final String insertSqlite;
        public final List<Object[]> sqliteRows;
        public final List<QueryCase> queries;
        public final List<String> identityColumns;

        GeneratedData(List<String> cassandraInserts, String createTableSqlite, String insertSqlite,
                      List<Object[]> sqliteRows, List<QueryCase> queries, List<String> identityColumns)
        {
            this.cassandraInserts = cassandraInserts;
            this.createTableSqlite = createTableSqlite;
            this.insertSqlite = insertSqlite;
            this.sqliteRows = sqliteRows;
            this.queries = queries;
            this.identityColumns = identityColumns;
        }
    }

    /**
     * Builds the random write program and the per-class EQ reads for one schema.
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
        int classes = Math.min(distinctValues, literals.size());
        String q = schema.qualifiedTable;
        String token = schema.type.label;

        List<String> inserts = new ArrayList<>();
        List<Object[]> sqliteRows = new ArrayList<>();
        String createTableSqlite;
        String insertSqlite;

        switch (schema.target)
        {
            case REGULAR:
            case CLUSTERING:
                // One row per (partition, class).  REGULAR gives each row its own partition; CLUSTERING
                // packs a random subset of distinct classes into each partition, so a partition holds
                // several clustering rows.  Either way (id, class) is unique, so id is unique per class.
                createTableSqlite = "CREATE TABLE " + schema.table + " (id INTEGER, cls TEXT, PRIMARY KEY (id, cls))";
                insertSqlite = "INSERT INTO " + schema.table + " (id, cls) VALUES (?, ?)";
                if (schema.target == Cursor2iSchemaGenerator.IndexTarget.REGULAR)
                {
                    for (int id = 0; id < targetRows; id++)
                    {
                        int k = rnd.nextInt(classes);
                        inserts.add("INSERT INTO " + q + " (id, idx) VALUES (" + id + ", " + literals.get(k) + ')');
                        sqliteRows.add(new Object[]{ id, token + ':' + k });
                    }
                }
                else
                {
                    int id = 0;
                    while (sqliteRows.size() < targetRows)
                    {
                        for (int k : randomClassSubset(rnd, classes))
                        {
                            inserts.add("INSERT INTO " + q + " (id, idx) VALUES (" + id + ", " + literals.get(k) + ')');
                            sqliteRows.add(new Object[]{ id, token + ':' + k });
                        }
                        id++;
                    }
                }
                break;

            case STATIC:
                // The static idx is one value per partition.  Each partition holds several clustering
                // rows (distinct c) that share the partition's class.  (id, c) is the row identity.
                createTableSqlite = "CREATE TABLE " + schema.table + " (id INTEGER, c INTEGER, cls TEXT, PRIMARY KEY (id, c))";
                insertSqlite = "INSERT INTO " + schema.table + " (id, c, cls) VALUES (?, ?, ?)";
                {
                    int id = 0;
                    while (sqliteRows.size() < targetRows)
                    {
                        int k = rnd.nextInt(classes);
                        int rows = 1 + rnd.nextInt(MAX_ROWS_PER_PARTITION);
                        for (int c = 0; c < rows; c++)
                        {
                            inserts.add("INSERT INTO " + q + " (id, c, idx) VALUES (" + id + ", " + c + ", " + literals.get(k) + ')');
                            sqliteRows.add(new Object[]{ id, c, token + ':' + k });
                        }
                        id++;
                    }
                }
                break;

            case PARTITION_KEY_COMPONENT:
                // part is a partition-key component.  Each partition is (id, part-class) and holds several
                // clustering rows (distinct c).  An EQ on part pins the class, so (id, c) is the identity.
                createTableSqlite = "CREATE TABLE " + schema.table + " (id INTEGER, cls TEXT, c INTEGER, PRIMARY KEY (id, cls, c))";
                insertSqlite = "INSERT INTO " + schema.table + " (id, cls, c) VALUES (?, ?, ?)";
                {
                    int id = 0;
                    while (sqliteRows.size() < targetRows)
                    {
                        int k = rnd.nextInt(classes);
                        int rows = 1 + rnd.nextInt(MAX_ROWS_PER_PARTITION);
                        for (int c = 0; c < rows; c++)
                        {
                            inserts.add("INSERT INTO " + q + " (id, part, c) VALUES (" + id + ", " + literals.get(k) + ", " + c + ')');
                            sqliteRows.add(new Object[]{ id, token + ':' + k, c });
                        }
                        id++;
                    }
                }
                break;

            default:
                throw new AssertionError("unhandled target " + schema.target);
        }

        // One EQ read per value class.  A class with no rows returns empty on both engines, which matches.
        String idCols = String.join(", ", schema.identityColumns);
        List<QueryCase> queries = new ArrayList<>();
        for (int k = 0; k < classes; k++)
        {
            String cassandra = "SELECT " + idCols + " FROM " + q + " WHERE " + schema.indexedColumn + " = " + literals.get(k);
            String sqlite = "SELECT " + idCols + " FROM " + schema.table + " WHERE cls = '" + token + ':' + k + '\'';
            queries.add(new QueryCase(cassandra, sqlite));
        }

        return new GeneratedData(inserts, createTableSqlite, insertSqlite, sqliteRows, queries, schema.identityColumns);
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
