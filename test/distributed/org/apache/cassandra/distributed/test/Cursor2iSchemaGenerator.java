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
 *   <li>Axis 5, the physical storage options ({@link StorageOptions}): the sstable format (BTI or BIG),
 *       the compaction strategy (unified or leveled), the clustering order (ascending or descending),
 *       and the row width (extra regular columns).  {@link #generateProduct} assigns one combination per
 *       schema, so every option value appears across the product without the full cross product; the
 *       days-long run mode widens this later.  BIG is a correctness parity axis only; the harness compares
 *       result sets and never asserts which read path a format takes.</li>
 * </ul>
 *
 * <p>The generator emits a {@link GeneratedSchema}: the CQL DDL (an optional {@code CREATE TYPE}, the
 * table, and the {@code legacy_local_table} index), a fixed five-row write program, one EQ query on the
 * indexed target, and the mirror image for the SQLite oracle.  Step 3's {@link Cursor2iDataGenerator}
 * builds the random data at scale on top of the same schema; the fixed five-row program stays as a cheap
 * smoke check.</p>
 *
 * <p>The oracle does not model the storage shape.  It tracks only the logical map from a row's identity
 * to which value class the row holds, with a quote-free token ({@code label:M} / {@code label:N} for the
 * fixed program, {@code label:<k>} for the scale program).  The Cassandra side uses the real typed
 * literal, so it is Cassandra's typed 2i EQ that is under test: if the index returns the wrong identity
 * set, the two id sets diverge and the compare fails.  Every projected identity column is an int, so the
 * compared projection needs no type-specific canonical form.</p>
 */
public final class Cursor2iSchemaGenerator
{
    /** Row identities 1..3 hold the match value; 4..5 hold the non-match value, for the fixed program. */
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
     * Axis 5: the physical storage options for one schema.  These do not change the logical result of a
     * read, so the oracle ignores them; they change how the data sits on disk, so the cursor read path
     * must navigate every combination and still return the same rows.
     */
    public static final class StorageOptions
    {
        final String format;      // "bti" or "big": the sstable format the load flushes to
        final String compaction;  // the compaction strategy class simple name
        final boolean reversed;   // true: the first clustering column is DESC (no effect on REGULAR)
        final int extraColumns;   // extra non-indexed regular int columns, to widen the row

        StorageOptions(String format, String compaction, boolean reversed, int extraColumns)
        {
            this.format = format;
            this.compaction = compaction;
            this.reversed = reversed;
            this.extraColumns = extraColumns;
        }

        String describe()
        {
            return format + '/' + compaction + (reversed ? "/desc" : "/asc") + "/+" + extraColumns + "col";
        }
    }

    /**
     * Assigns axis-5 storage options for schema {@code n}.  Independent bits of {@code n} vary the format,
     * the compaction strategy, and the clustering order; {@code n mod 3} varies the row width.  So every
     * option value appears across the product; this is a covering set, not the full cross product.  The
     * days-long run mode widens it later.
     */
    private static StorageOptions storageFor(int n)
    {
        String format = (n & 1) == 0 ? "bti" : "big";
        String compaction = (n & 2) == 0 ? "UnifiedCompactionStrategy" : "LeveledCompactionStrategy";
        boolean reversed = (n & 4) != 0;
        int extraColumns = n % 3;
        return new StorageOptions(format, compaction, reversed, extraColumns);
    }

    /** The extra regular column names for a row width: {@code []}, {@code [r0]}, or {@code [r0, r1]}. */
    static List<String> extraColumnNames(int count)
    {
        List<String> names = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            names.add("r" + i);
        return names;
    }

    /** The column-definition fragment for the extra columns, e.g. {@code ", r0 int, r1 int"} or "". */
    static String extraColumnDefs(int count)
    {
        StringBuilder sb = new StringBuilder();
        for (String name : extraColumnNames(count))
            sb.append(", ").append(name).append(" int");
        return sb.toString();
    }

    /** The column-name fragment for an INSERT, e.g. {@code ", r0, r1"} or "". */
    static String extraColumnList(int count)
    {
        StringBuilder sb = new StringBuilder();
        for (String name : extraColumnNames(count))
            sb.append(", ").append(name);
        return sb.toString();
    }

    /** The value fragment for an INSERT, one repeat of {@code value} per extra column, e.g. {@code ", 7, 7"}. */
    static String extraColumnValues(int count, int value)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++)
            sb.append(", ").append(value);
        return sb.toString();
    }

    /**
     * Axis 2: one indexed column type, plus its value domain.  {@code cqlType} may reference {@code %s},
     * replaced by the per-schema UDT name; {@code typeDdl} is the {@code CREATE TYPE} such a type needs,
     * or null.  {@code values} is a list of two or more distinct, valid CQL literals of the type; the data
     * generator draws value classes from it, and the fixed program uses the first two as match and
     * non-match.  The oracle never sees a literal, only the value-class token.
     */
    public static final class TypeSpec
    {
        final String label;            // stable, quote-free identity for this type in tokens and names
        final String cqlType;          // the CQL column type, with %s for the UDT name when needed
        final String typeDdl;          // CREATE TYPE body (columns only), or null when no UDT is needed
        final List<String> values;     // two or more distinct CQL literals; the type's value domain
        final String matchLiteral;     // values.get(0); the fixed program's match literal
        final String nonMatchLiteral;  // values.get(1); the fixed program's non-match literal
        final boolean frozenCollection;// a frozen collection: a legacy index must target full(col)

        TypeSpec(String label, String cqlType, String typeDdl, List<String> values)
        {
            this(label, cqlType, typeDdl, values, false);
        }

        TypeSpec(String label, String cqlType, String typeDdl, List<String> values, boolean frozenCollection)
        {
            if (values.size() < 2)
                throw new IllegalArgumentException("type " + label + " needs at least two distinct values");
            this.label = label;
            this.cqlType = cqlType;
            this.typeDdl = typeDdl;
            this.values = values;
            this.matchLiteral = values.get(0);
            this.nonMatchLiteral = values.get(1);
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
     * pairs with every {@link IndexTarget}.  Each type carries several distinct literals as its value
     * domain; boolean has only two, which caps its value-class count.
     */
    public static final List<TypeSpec> TYPES = buildTypes();

    private static List<TypeSpec> buildTypes()
    {
        List<TypeSpec> t = new ArrayList<>();
        t.add(new TypeSpec("int", "int", null, List.of("10", "11", "12", "13")));
        t.add(new TypeSpec("bigint", "bigint", null, List.of("100", "101", "102", "103")));
        t.add(new TypeSpec("text", "text", null, List.of("'t0'", "'t1'", "'t2'", "'t3'")));
        t.add(new TypeSpec("ascii", "ascii", null, List.of("'a0'", "'a1'", "'a2'", "'a3'")));
        t.add(new TypeSpec("uuid", "uuid", null,
                           List.of("00000000-0000-0000-0000-000000000001",
                                   "00000000-0000-0000-0000-000000000002",
                                   "00000000-0000-0000-0000-000000000003",
                                   "00000000-0000-0000-0000-000000000004")));
        t.add(new TypeSpec("timeuuid", "timeuuid", null,
                           List.of("6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                                   "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
                                   "6ba7b810-9dad-11d1-80b4-00c04fd430ca",
                                   "6ba7b810-9dad-11d1-80b4-00c04fd430cb")));
        t.add(new TypeSpec("boolean", "boolean", null, List.of("true", "false")));
        t.add(new TypeSpec("decimal", "decimal", null, List.of("1.5", "2.5", "3.5", "4.5")));
        t.add(new TypeSpec("varint", "varint", null, List.of("1000", "1001", "1002", "1003")));
        t.add(new TypeSpec("blob", "blob", null, List.of("0x01", "0x02", "0x03", "0x04")));
        t.add(new TypeSpec("inet", "inet", null,
                           List.of("'127.0.0.1'", "'127.0.0.2'", "'127.0.0.3'", "'127.0.0.4'")));
        t.add(new TypeSpec("date", "date", null,
                           List.of("'2020-01-01'", "'2020-01-02'", "'2020-01-03'", "'2020-01-04'")));
        t.add(new TypeSpec("time", "time", null,
                           List.of("'08:00:00'", "'08:00:01'", "'08:00:02'", "'08:00:03'")));
        t.add(new TypeSpec("timestamp", "timestamp", null,
                           List.of("'2020-01-01T00:00:00.000+0000'",
                                   "'2020-01-01T00:00:01.000+0000'",
                                   "'2020-01-01T00:00:02.000+0000'",
                                   "'2020-01-01T00:00:03.000+0000'")));
        t.add(new TypeSpec("smallint", "smallint", null, List.of("10", "11", "12", "13")));
        t.add(new TypeSpec("tinyint", "tinyint", null, List.of("10", "11", "12", "13")));
        t.add(new TypeSpec("float", "float", null, List.of("1.5", "2.5", "3.5", "4.5")));
        t.add(new TypeSpec("double", "double", null, List.of("1.5", "2.5", "3.5", "4.5")));
        t.add(new TypeSpec("frozen_list", "frozen<list<int>>", null,
                           List.of("[1, 2, 3]", "[4, 5, 6]", "[7, 8, 9]", "[10, 11, 12]"), true));
        t.add(new TypeSpec("tuple", "tuple<int, text>", null,
                           List.of("(1, 'a')", "(2, 'b')", "(3, 'c')", "(4, 'd')")));
        t.add(new TypeSpec("udt", "frozen<%s>", "a int, b text",
                           List.of("{a: 1, b: 'x'}", "{a: 2, b: 'y'}", "{a: 3, b: 'z'}", "{a: 4, b: 'w'}")));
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
        public final StorageOptions storage; // axis 5: sstable format, compaction, clustering order, width
        public final String table;          // unqualified table name, unique per generation
        public final String qualifiedTable; // keyspace-qualified table name
        public final String index;          // index name, unique per generation
        public final String udtName;        // unqualified UDT name, or null
        public final String indexedColumn;  // the indexed column: idx, or part for a pk component
        public final List<String> identityColumns; // int key columns the query projects to identify a row

        public final String createTypeCql;  // CREATE TYPE, or null
        public final String createTableCql;
        public final String createIndexCql;
        public final List<String> insertCql;// the fixed five-row write program
        public final String eqQueryCql;      // SELECT id ... WHERE <indexed target> = <match literal>

        public final String createTableSqlite;
        public final String insertSqlite;    // one prepared INSERT, bound per row
        public final List<Object[]> sqliteRows;
        public final String eqQuerySqlite;

        public final List<Integer> expectedIds; // MATCH_IDS, the identities the fixed EQ must return

        GeneratedSchema(IndexTarget target, TypeSpec type, StorageOptions storage, String table,
                        String qualifiedTable, String index,
                        String udtName, String indexedColumn, List<String> identityColumns,
                        String createTypeCql, String createTableCql, String createIndexCql,
                        List<String> insertCql, String eqQueryCql,
                        String createTableSqlite, String insertSqlite, List<Object[]> sqliteRows,
                        String eqQuerySqlite, List<Integer> expectedIds)
        {
            this.target = target;
            this.type = type;
            this.storage = storage;
            this.table = table;
            this.qualifiedTable = qualifiedTable;
            this.index = index;
            this.udtName = udtName;
            this.indexedColumn = indexedColumn;
            this.identityColumns = identityColumns;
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
            return target + " / " + type.label + " / " + storage.describe();
        }
    }

    /**
     * Generates every (target, type) pair in a stable order: the full axis-1 x axis-2 product.  The
     * harness walks the product for complete coverage; {@link #generate} is the seam a later seeded fuzz
     * uses to pick one pair at random.
     */
    public static List<GeneratedSchema> generateProduct(String keyspace)
    {
        List<GeneratedSchema> out = new ArrayList<>();
        int n = 0;
        for (IndexTarget target : IndexTarget.values())
            for (TypeSpec type : TYPES)
            {
                out.add(build(keyspace, n, target, type, storageFor(n)));
                n++;
            }
        return out;
    }

    /** Picks one (target, type) pair at random.  The seam for the seeded fuzz loop of later steps. */
    public static GeneratedSchema generate(String keyspace, long seed)
    {
        Random rnd = new Random(seed);
        IndexTarget target = IndexTarget.values()[rnd.nextInt(IndexTarget.values().length)];
        TypeSpec type = TYPES.get(rnd.nextInt(TYPES.size()));
        int n = (int) (seed & 0x7fffffff);
        return build(keyspace, n, target, type, storageFor(n));
    }

    private static GeneratedSchema build(String keyspace, int n, IndexTarget target, TypeSpec type,
                                         StorageOptions storage)
    {
        String table = "tbl_" + n;
        String index = "idx_" + n;
        String udtName = type.needsUdt() ? "udt_" + n : null;
        String cqlType = type.needsUdt() ? String.format(type.cqlType, udtName) : type.cqlType;
        String qualified = keyspace + '.' + table;

        String createTypeCql = type.needsUdt()
                               ? "CREATE TYPE " + keyspace + '.' + udtName + " (" + type.typeDdl + ')'
                               : null;

        // The identity columns are always int, so the compared projection is type-free.  The indexed
        // column sits where axis 1 puts it; the index is always a legacy local-table index.  Axis 5 adds
        // extra regular columns (the row width) and a WITH clause (the clustering order and the compaction
        // strategy); the format is set on the node before the flush, so it is not part of the DDL.
        String extraDefs = extraColumnDefs(storage.extraColumns);
        String createTableCql;
        String indexedColumn;
        List<String> identityColumns;
        switch (target)
        {
            case REGULAR:
                createTableCql = "CREATE TABLE " + qualified + " (id int PRIMARY KEY, idx " + cqlType + extraDefs + ')';
                indexedColumn = "idx";
                identityColumns = List.of("id");
                break;
            case CLUSTERING:
                createTableCql = "CREATE TABLE " + qualified + " (id int, idx " + cqlType + extraDefs + ", PRIMARY KEY (id, idx))";
                indexedColumn = "idx";
                identityColumns = List.of("id");
                break;
            case STATIC:
                createTableCql = "CREATE TABLE " + qualified + " (id int, c int, idx " + cqlType + " STATIC" + extraDefs + ", PRIMARY KEY (id, c))";
                indexedColumn = "idx";
                identityColumns = List.of("id", "c");
                break;
            case PARTITION_KEY_COMPONENT:
                createTableCql = "CREATE TABLE " + qualified + " (id int, part " + cqlType + ", c int" + extraDefs + ", PRIMARY KEY ((id, part), c))";
                indexedColumn = "part";
                identityColumns = List.of("id", "c");
                break;
            default:
                throw new AssertionError("unhandled target " + target);
        }
        createTableCql += withClause(target, storage, indexedColumn);

        // A legacy index on a frozen collection must target the whole value with full(col); a bare
        // reference defaults to values() and CreateIndexStatement rejects it.  Non-collection types
        // (scalars, tuple, UDT) must use a simple target.
        String indexTarget = type.frozenCollection ? "full(" + indexedColumn + ')' : indexedColumn;
        String createIndexCql = "CREATE INDEX " + index + " ON " + qualified
                                + " (" + indexTarget + ") USING 'legacy_local_table'";

        List<String> insertCql = new ArrayList<>();
        for (int id : MATCH_IDS)
            insertCql.add(insertRow(qualified, target, id, type.matchLiteral, storage.extraColumns));
        for (int id : NON_MATCH_IDS)
            insertCql.add(insertRow(qualified, target, id, type.nonMatchLiteral, storage.extraColumns));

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

        return new GeneratedSchema(target, type, storage, table, qualified, index, udtName, indexedColumn,
                                   identityColumns,
                                   createTypeCql, createTableCql, createIndexCql, insertCql, eqQueryCql,
                                   createTableSqlite, insertSqlite, sqliteRows, eqQuerySqlite, expectedIds);
    }

    private static String insertRow(String qualified, IndexTarget target, int id, String literal, int extraColumns)
    {
        String cols = extraColumnList(extraColumns);
        String vals = extraColumnValues(extraColumns, id);
        switch (target)
        {
            case REGULAR:
            case CLUSTERING:
                return "INSERT INTO " + qualified + " (id, idx" + cols + ") VALUES (" + id + ", " + literal + vals + ')';
            case STATIC:
                return "INSERT INTO " + qualified + " (id, c, idx" + cols + ") VALUES (" + id + ", 0, " + literal + vals + ')';
            case PARTITION_KEY_COMPONENT:
                return "INSERT INTO " + qualified + " (id, part, c" + cols + ") VALUES (" + id + ", " + literal + ", 0" + vals + ')';
            default:
                throw new AssertionError("unhandled target " + target);
        }
    }

    /**
     * Builds the {@code WITH} clause for a table: the clustering order when the shape has a clustering
     * column and axis 5 asks for descending order, and the compaction strategy always.  The sstable format
     * is not a table property; the harness sets it on the node before the flush.
     */
    private static String withClause(IndexTarget target, StorageOptions storage, String indexedColumn)
    {
        String clusteringCol = clusteringColumn(target, indexedColumn);
        StringBuilder sb = new StringBuilder(" WITH ");
        if (clusteringCol != null && storage.reversed)
            sb.append("CLUSTERING ORDER BY (").append(clusteringCol).append(" DESC) AND ");
        sb.append("compaction = {'class': '").append(storage.compaction).append("'}");
        return sb.toString();
    }

    /** The first clustering column of a shape, or null when the shape has none (REGULAR). */
    private static String clusteringColumn(IndexTarget target, String indexedColumn)
    {
        switch (target)
        {
            case CLUSTERING:
                return indexedColumn; // idx is the clustering column
            case STATIC:
            case PARTITION_KEY_COMPONENT:
                return "c";
            case REGULAR:
            default:
                return null;
        }
    }
}
