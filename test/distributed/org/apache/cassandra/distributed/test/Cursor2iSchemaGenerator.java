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
import java.util.Random;

/**
 * Random schema generator for the cursor 2i SQLite query differential (CASSANDRA-21706), step 2.
 *
 * <p>This is the schema-generator seam named in plans/cursor-2i-differential-expansion.md.  One place
 * builds a legacy-2i schema and its index from the axis knobs.  Two axes live here:</p>
 * <ul>
 *   <li>Axis 1, the index target: a regular column, a static column, a clustering column, or a
 *       partition-key component.  Collection map keys, values, and entries are a separate target
 *       family; the plan defers them to sequencing step 7, so they are not generated here.</li>
 *   <li>Axis 2, the indexed column type: the full native type set, plus a frozen collection, a tuple,
 *       and a UDT.</li>
 * </ul>
 *
 * <p>The generator emits a {@link GeneratedSchema}: the CQL DDL (an optional {@code CREATE TYPE}, the
 * table, and the {@code legacy_local_table} index), a fixed five-row write program, one EQ query on the
 * indexed target, and the mirror image for the SQLite oracle.  Later steps add the random data generator
 * (step 3) and the random query generator (step 4) on the same seams; step 2 keeps the data and the
 * query fixed so the harness stays green while the schema varies.</p>
 *
 * <p>The oracle does not model the storage shape.  It tracks only the logical map from a row's identity
 * to whether that row holds the match value, with a quote-free token ({@code label:M} / {@code label:N}).
 * The Cassandra side uses the real typed literal, so it is Cassandra's typed 2i EQ that is under test:
 * if the index returns the wrong identity set, the two id sets diverge and the compare fails.  The
 * identity column is always {@code id int}, so the compared projection needs no type-specific canonical
 * form; that arrives with the value axes in later steps.</p>
 */
public final class Cursor2iSchemaGenerator
{
    /** Row identities 1..3 hold the match value; 4..5 hold the non-match value. */
    static final int[] MATCH_IDS = { 1, 2, 3 };
    static final int[] NON_MATCH_IDS = { 4, 5 };

    /** Axis 1: where the indexed column sits in the schema. */
    public enum IndexTarget
    {
        REGULAR,
        CLUSTERING,
        STATIC,
        PARTITION_KEY_COMPONENT
    }

    /**
     * Axis 2: one indexed column type.  {@code cqlType} may reference {@code %s}, replaced by the
     * per-schema UDT name; {@code typeDdl} is the {@code CREATE TYPE} such a type needs, or null.
     * The two literals are valid CQL for the type; the oracle never sees them, only the match token.
     */
    public static final class TypeSpec
    {
        final String label;            // stable, quote-free identity for this type in tokens and names
        final String cqlType;          // the CQL column type, with %s for the UDT name when needed
        final String typeDdl;          // CREATE TYPE body (columns only), or null when no UDT is needed
        final String matchLiteral;     // CQL literal the match rows and the EQ predicate use
        final String nonMatchLiteral;  // CQL literal the non-match rows use
        final boolean frozenCollection;// a frozen collection: a legacy index must target full(col)

        TypeSpec(String label, String cqlType, String typeDdl, String matchLiteral, String nonMatchLiteral)
        {
            this(label, cqlType, typeDdl, matchLiteral, nonMatchLiteral, false);
        }

        TypeSpec(String label, String cqlType, String typeDdl, String matchLiteral, String nonMatchLiteral,
                 boolean frozenCollection)
        {
            this.label = label;
            this.cqlType = cqlType;
            this.typeDdl = typeDdl;
            this.matchLiteral = matchLiteral;
            this.nonMatchLiteral = nonMatchLiteral;
            this.frozenCollection = frozenCollection;
        }

        boolean needsUdt()
        {
            return typeDdl != null;
        }
    }

    /**
     * Axis 2's catalog: the full native type set, plus one frozen collection, one tuple, and one UDT.
     * Every type here is a legal partition-key, clustering, static, and regular column, so every type
     * pairs with every {@link IndexTarget}.
     */
    public static final List<TypeSpec> TYPES = buildTypes();

    private static List<TypeSpec> buildTypes()
    {
        List<TypeSpec> t = new ArrayList<>();
        t.add(new TypeSpec("int", "int", null, "7", "99"));
        t.add(new TypeSpec("bigint", "bigint", null, "7", "99"));
        t.add(new TypeSpec("text", "text", null, "'match'", "'other'"));
        t.add(new TypeSpec("ascii", "ascii", null, "'match'", "'other'"));
        t.add(new TypeSpec("uuid", "uuid",
                           null,
                           "11111111-1111-1111-1111-111111111111",
                           "22222222-2222-2222-2222-222222222222"));
        t.add(new TypeSpec("timeuuid", "timeuuid",
                           null,
                           "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                           "6ba7b811-9dad-11d1-80b4-00c04fd430c8"));
        t.add(new TypeSpec("boolean", "boolean", null, "true", "false"));
        t.add(new TypeSpec("decimal", "decimal", null, "1.5", "2.5"));
        t.add(new TypeSpec("varint", "varint", null, "100", "200"));
        t.add(new TypeSpec("blob", "blob", null, "0x0102", "0x0304"));
        t.add(new TypeSpec("inet", "inet", null, "'127.0.0.1'", "'10.0.0.1'"));
        t.add(new TypeSpec("date", "date", null, "'2020-01-01'", "'2021-06-15'"));
        t.add(new TypeSpec("time", "time", null, "'08:00:00'", "'09:30:00'"));
        t.add(new TypeSpec("timestamp", "timestamp",
                           null,
                           "'2020-01-01T00:00:00.000+0000'",
                           "'2021-06-15T12:00:00.000+0000'"));
        t.add(new TypeSpec("smallint", "smallint", null, "7", "99"));
        t.add(new TypeSpec("tinyint", "tinyint", null, "7", "99"));
        t.add(new TypeSpec("float", "float", null, "1.5", "2.5"));
        t.add(new TypeSpec("double", "double", null, "1.5", "2.5"));
        t.add(new TypeSpec("frozen_list", "frozen<list<int>>", null, "[1, 2, 3]", "[4, 5, 6]", true));
        t.add(new TypeSpec("tuple", "tuple<int, text>", null, "(1, 'a')", "(2, 'b')"));
        t.add(new TypeSpec("udt", "frozen<%s>", "a int, b text", "{a: 1, b: 'x'}", "{a: 2, b: 'y'}"));
        return t;
    }

    private Cursor2iSchemaGenerator()
    {
    }

    /**
     * The generated schema for one (target, type) pair: every statement the harness runs, on both
     * engines, plus the identities the EQ query must return.
     */
    public static final class GeneratedSchema
    {
        public final IndexTarget target;
        public final TypeSpec type;
        public final String table;          // unqualified table name, unique per generation
        public final String index;          // index name, unique per generation
        public final String udtName;        // unqualified UDT name, or null

        public final String createTypeCql;  // CREATE TYPE, or null
        public final String createTableCql;
        public final String createIndexCql;
        public final List<String> insertCql;// the five-row write program
        public final String eqQueryCql;      // SELECT id ... WHERE <indexed target> = <match literal>

        public final String createTableSqlite;
        public final String insertSqlite;    // one prepared INSERT, bound per row
        public final List<Object[]> sqliteRows;
        public final String eqQuerySqlite;

        public final List<Integer> expectedIds; // MATCH_IDS, the identities the EQ must return

        GeneratedSchema(IndexTarget target, TypeSpec type, String table, String index, String udtName,
                        String createTypeCql, String createTableCql, String createIndexCql,
                        List<String> insertCql, String eqQueryCql,
                        String createTableSqlite, String insertSqlite, List<Object[]> sqliteRows,
                        String eqQuerySqlite, List<Integer> expectedIds)
        {
            this.target = target;
            this.type = type;
            this.table = table;
            this.index = index;
            this.udtName = udtName;
            this.createTypeCql = createTypeCql;
            this.createTableCql = createTableCql;
            this.createIndexCql = createIndexCql;
            this.insertCql = insertCql;
            this.eqQueryCql = eqQueryCql;
            this.createTableSqlite = createTableSqlite;
            this.insertSqlite = insertSqlite;
            this.sqliteRows = sqliteRows;
            this.eqQuerySqlite = eqQuerySqlite;
            this.expectedIds = expectedIds;
        }

        public String describe()
        {
            return target + " / " + type.label;
        }
    }

    /**
     * Generates every (target, type) pair in a stable order: the full axis-1 x axis-2 product.  Step 2
     * walks the product for complete coverage; {@link #generate} is the seam a later seeded fuzz uses to
     * pick one pair at random.
     */
    public static List<GeneratedSchema> generateProduct(String keyspace)
    {
        List<GeneratedSchema> out = new ArrayList<>();
        int n = 0;
        for (IndexTarget target : IndexTarget.values())
            for (TypeSpec type : TYPES)
                out.add(build(keyspace, n++, target, type));
        return out;
    }

    /** Picks one (target, type) pair at random.  The seam for the seeded fuzz loop of later steps. */
    public static GeneratedSchema generate(String keyspace, long seed)
    {
        Random rnd = new Random(seed);
        IndexTarget target = IndexTarget.values()[rnd.nextInt(IndexTarget.values().length)];
        TypeSpec type = TYPES.get(rnd.nextInt(TYPES.size()));
        return build(keyspace, (int) (seed & 0x7fffffff), target, type);
    }

    private static GeneratedSchema build(String keyspace, int n, IndexTarget target, TypeSpec type)
    {
        String table = "tbl_" + n;
        String index = "idx_" + n;
        String udtName = type.needsUdt() ? "udt_" + n : null;
        String cqlType = type.needsUdt() ? String.format(type.cqlType, udtName) : type.cqlType;
        String qualified = keyspace + '.' + table;

        String createTypeCql = type.needsUdt()
                               ? "CREATE TYPE " + keyspace + '.' + udtName + " (" + type.typeDdl + ')'
                               : null;

        // The identity column id is always int, so the compared projection is type-free.  The indexed
        // column sits where axis 1 puts it; the index is always a legacy local-table index.
        String createTableCql;
        String indexedColumn;
        switch (target)
        {
            case REGULAR:
                createTableCql = "CREATE TABLE " + qualified + " (id int PRIMARY KEY, idx " + cqlType + ')';
                indexedColumn = "idx";
                break;
            case CLUSTERING:
                createTableCql = "CREATE TABLE " + qualified + " (id int, idx " + cqlType + ", PRIMARY KEY (id, idx))";
                indexedColumn = "idx";
                break;
            case STATIC:
                createTableCql = "CREATE TABLE " + qualified + " (id int, c int, idx " + cqlType + " STATIC, PRIMARY KEY (id, c))";
                indexedColumn = "idx";
                break;
            case PARTITION_KEY_COMPONENT:
                createTableCql = "CREATE TABLE " + qualified + " (id int, part " + cqlType + ", c int, PRIMARY KEY ((id, part), c))";
                indexedColumn = "part";
                break;
            default:
                throw new AssertionError("unhandled target " + target);
        }

        // A legacy index on a frozen collection must target the whole value with full(col); a bare
        // reference defaults to values() and CreateIndexStatement rejects it.  Non-collection types
        // (scalars, tuple, UDT) must use a simple target.
        String indexTarget = type.frozenCollection ? "full(" + indexedColumn + ')' : indexedColumn;
        String createIndexCql = "CREATE INDEX " + index + " ON " + qualified
                                + " (" + indexTarget + ") USING 'legacy_local_table'";

        List<String> insertCql = new ArrayList<>();
        for (int id : MATCH_IDS)
            insertCql.add(insertRow(qualified, target, indexedColumn, id, type.matchLiteral));
        for (int id : NON_MATCH_IDS)
            insertCql.add(insertRow(qualified, target, indexedColumn, id, type.nonMatchLiteral));

        String eqQueryCql = "SELECT id FROM " + qualified + " WHERE " + indexedColumn + " = " + type.matchLiteral;

        // The oracle mirrors only id -> match membership.  A quote-free token keeps the embedded query
        // literal safe and keeps match distinct from non-match.
        String matchToken = type.label + ":M";
        String nonMatchToken = type.label + ":N";
        List<Object[]> sqliteRows = new ArrayList<>();
        for (int id : MATCH_IDS)
            sqliteRows.add(new Object[]{ id, matchToken });
        for (int id : NON_MATCH_IDS)
            sqliteRows.add(new Object[]{ id, nonMatchToken });

        String createTableSqlite = "CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, idx TEXT)";
        String insertSqlite = "INSERT INTO " + table + " (id, idx) VALUES (?, ?)";
        String eqQuerySqlite = "SELECT id FROM " + table + " WHERE idx = '" + matchToken + '\'';

        List<Integer> expectedIds = new ArrayList<>();
        for (int id : MATCH_IDS)
            expectedIds.add(id);

        return new GeneratedSchema(target, type, table, index, udtName,
                                   createTypeCql, createTableCql, createIndexCql, insertCql, eqQueryCql,
                                   createTableSqlite, insertSqlite, sqliteRows, eqQuerySqlite, expectedIds);
    }

    private static String insertRow(String qualified, IndexTarget target, String indexedColumn, int id, String literal)
    {
        switch (target)
        {
            case REGULAR:
            case CLUSTERING:
                return "INSERT INTO " + qualified + " (id, idx) VALUES (" + id + ", " + literal + ')';
            case STATIC:
                return "INSERT INTO " + qualified + " (id, c, idx) VALUES (" + id + ", 0, " + literal + ')';
            case PARTITION_KEY_COMPONENT:
                return "INSERT INTO " + qualified + " (id, part, c) VALUES (" + id + ", " + literal + ", 0)";
            default:
                throw new AssertionError("unhandled target " + target);
        }
    }
}
