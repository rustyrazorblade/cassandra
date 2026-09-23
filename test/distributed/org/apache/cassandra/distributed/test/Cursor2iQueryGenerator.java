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
import java.util.List;

import org.apache.cassandra.distributed.test.Cursor2iSchemaGenerator.GeneratedSchema;
import org.apache.cassandra.distributed.test.Cursor2iSchemaGenerator.IndexTarget;

/**
 * Random query generator for the cursor 2i SQLite query differential (CASSANDRA-21706), step 4.
 *
 * <p>This is the query-generator seam named in plans/cursor-2i-differential-expansion.md.  One place builds
 * the valid read shapes for a {@link GeneratedSchema} (axis 3).  Each shape is expressed for both engines:
 * the Cassandra side restricts the real typed columns; the SQLite side restricts the value-class token and
 * the int key columns, so the two return the same identity set.  The generator emits only shapes that are
 * valid CQL for the schema; it never emits a shape the server would reject.</p>
 *
 * <h2>The valid shapes (legacy 2i on Cassandra 6.0)</h2>
 * <ul>
 *   <li>EQ on the indexed column, one per value class.  Valid, no ALLOW FILTERING.</li>
 *   <li>IN on the indexed column.  A scalar legacy 2i is EQ-only, so IN needs ALLOW FILTERING and runs by
 *       filtering.  This is the harness's ALLOW FILTERING coverage.</li>
 *   <li>Index EQ plus a full partition-key restriction.  Valid, no ALLOW FILTERING.</li>
 *   <li>Index EQ plus a partition-key restriction plus a clustering slice, on the partition-key-component
 *       shape only.  Valid, no ALLOW FILTERING.  The indexed column is a real partition-key part, so the
 *       read pushes the clustering slice down.</li>
 *   <li>Two indexes on one table: a second legacy 2i on the int clustering column, then EQ on both the
 *       indexed column and the clustering column, with ALLOW FILTERING.  The clustering column is
 *       restricted without the partition key, so the query filters; both indexes are candidates.  The
 *       STATIC and partition-key-component shapes both have the spare int clustering column.</li>
 * </ul>
 *
 * <p>Some shapes are deliberately not generated.  Partition-key IN combined with an index restriction is a
 * hard reject on Cassandra 6.0, even with ALLOW FILTERING, so it is never a candidate.  A clustering slice
 * on the CLUSTERING shape's indexed column is skipped: that column is the typed value, and the value-class
 * token does not preserve the type's sort order, so a range on it is not expressible in the oracle.  The
 * clustering slice is not generated for the STATIC shape either: a static-column 2i EQ combined with a
 * clustering restriction, without ALLOW FILTERING, returns no rows on Cassandra 6.0.  The cursor path and
 * the iterator path return the same empty result, so it is a pre-existing behaviour, not a cursor
 * difference, and the SQLite reference cannot model it.</p>
 */
public final class Cursor2iQueryGenerator
{
    /** The number of value classes each multi-class shape samples, to keep the query count bounded. */
    private static final int SAMPLED_CLASSES = 2;
    /** The partition ids each partition-restricted shape samples.  Any id is correct; these may match. */
    private static final int[] SAMPLED_IDS = { 0, 1 };
    /** The clustering slice lower bound, and the clustering EQ value, for the sampled shapes. */
    private static final int SLICE_BOUND = 1;
    private static final int CLUSTERING_EQ = 0;

    private Cursor2iQueryGenerator()
    {
    }

    /** One read, expressed for both engines.  Cassandra restricts typed columns; SQLite the class token. */
    public static final class QueryCase
    {
        public final String label;        // the shape, for a failure message
        public final String cassandraCql;
        public final String sqliteCql;

        QueryCase(String label, String cassandraCql, String sqliteCql)
        {
            this.label = label;
            this.cassandraCql = cassandraCql;
            this.sqliteCql = sqliteCql;
        }
    }

    /** The reads for one schema, plus any extra index DDL a shape needs (the two-index shape). */
    public static final class GeneratedQueries
    {
        public final List<String> extraIndexes;
        public final List<QueryCase> queries;

        GeneratedQueries(List<String> extraIndexes, List<QueryCase> queries)
        {
            this.extraIndexes = extraIndexes;
            this.queries = queries;
        }
    }

    /**
     * Builds every valid read shape for one schema.
     *
     * @param schema         the generated schema, from {@link Cursor2iSchemaGenerator}
     * @param distinctValues the value-class count the data generator used, so tokens line up
     */
    public static GeneratedQueries generate(GeneratedSchema schema, int distinctValues)
    {
        int classes = Cursor2iDataGenerator.classCount(schema, distinctValues);
        int sampled = Math.min(SAMPLED_CLASSES, classes);
        String q = schema.qualifiedTable;
        String t = schema.table;
        String col = schema.indexedColumn;
        List<String> lits = schema.type.values;
        String idCols = String.join(", ", schema.identityColumns);
        boolean pkcTarget = schema.target == IndexTarget.PARTITION_KEY_COMPONENT;
        boolean hasClustering = schema.target == IndexTarget.STATIC || pkcTarget;

        List<String> extraIndexes = new ArrayList<>();
        List<QueryCase> queries = new ArrayList<>();

        // EQ on the indexed column, one per value class.
        for (int k = 0; k < classes; k++)
        {
            queries.add(new QueryCase("eq",
                                      "SELECT " + idCols + " FROM " + q + " WHERE " + col + " = " + lits.get(k),
                                      "SELECT " + idCols + " FROM " + t + " WHERE cls = '" + token(schema, k) + '\''));
        }

        // IN on the indexed column, with ALLOW FILTERING (a scalar legacy 2i is EQ-only).
        if (classes >= 2)
        {
            queries.add(new QueryCase("in-allow-filtering",
                                      "SELECT " + idCols + " FROM " + q + " WHERE " + col
                                      + " IN (" + lits.get(0) + ", " + lits.get(1) + ") ALLOW FILTERING",
                                      "SELECT " + idCols + " FROM " + t + " WHERE cls IN ('"
                                      + token(schema, 0) + "', '" + token(schema, 1) + "')"));
        }

        // Index EQ plus a full partition-key restriction.  id completes the partition key in every shape.
        for (int k = 0; k < sampled; k++)
        {
            for (int id : SAMPLED_IDS)
            {
                queries.add(new QueryCase("eq+partition",
                                          "SELECT " + idCols + " FROM " + q + " WHERE " + col + " = " + lits.get(k) + " AND id = " + id,
                                          "SELECT " + idCols + " FROM " + t + " WHERE cls = '" + token(schema, k) + "' AND id = " + id));
            }
        }

        // Index EQ plus a full partition restriction plus a clustering slice.  Only the
        // partition-key-component shape gets this.  Its indexed column is a real partition-key part, so
        // the read pushes the clustering slice down and returns the sliced rows.  The STATIC shape is left
        // out on purpose: a static-column 2i EQ combined with a clustering restriction, without ALLOW
        // FILTERING, returns no rows on Cassandra 6.0.  This is a pre-existing behaviour; the cursor path
        // and the iterator path return the same empty result, so it is not a cursor difference, and the
        // SQLite reference cannot model it.
        if (pkcTarget)
        {
            for (int k = 0; k < sampled; k++)
            {
                for (int id : SAMPLED_IDS)
                {
                    queries.add(new QueryCase("eq+partition+slice",
                                              "SELECT " + idCols + " FROM " + q + " WHERE " + col + " = " + lits.get(k) + " AND id = " + id + " AND c >= " + SLICE_BOUND,
                                              "SELECT " + idCols + " FROM " + t + " WHERE cls = '" + token(schema, k) + "' AND id = " + id + " AND c >= " + SLICE_BOUND));
                }
            }
        }

        // Two indexes on one table: a second legacy 2i on the int clustering column, then EQ on both the
        // indexed column and the clustering column.  The clustering column is restricted without the
        // partition key, so the query needs ALLOW FILTERING; it then runs by filtering, and both indexes
        // are candidates.  The STATIC and partition-key-component shapes both have the spare int clustering
        // column, and both return the correct rows through the filter path.
        if (hasClustering)
        {
            String secondIndex = schema.index + "_c";
            extraIndexes.add("CREATE INDEX " + secondIndex + " ON " + q + " (c) USING 'legacy_local_table'");
            for (int k = 0; k < sampled; k++)
            {
                queries.add(new QueryCase("two-index",
                                          "SELECT " + idCols + " FROM " + q + " WHERE " + col + " = " + lits.get(k) + " AND c = " + CLUSTERING_EQ + " ALLOW FILTERING",
                                          "SELECT " + idCols + " FROM " + t + " WHERE cls = '" + token(schema, k) + "' AND c = " + CLUSTERING_EQ));
            }
        }

        return new GeneratedQueries(extraIndexes, queries);
    }

    private static String token(GeneratedSchema schema, int k)
    {
        return Cursor2iDataGenerator.classToken(schema, k);
    }
}
