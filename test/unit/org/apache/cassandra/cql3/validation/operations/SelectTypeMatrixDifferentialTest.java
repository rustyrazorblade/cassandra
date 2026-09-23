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

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.cql3.oracle.SqliteOracle.Col;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.IntegerType;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle that crosses each SQLite-mappable CQL scalar type with each operation it
 * supports, with SQLite as the reference engine.  The test seeds identical rows into Cassandra and
 * into SQLite, runs the equivalent query on each, and compares the results.
 *
 * <p>Every value maps to one of four SQLite storage classes, so the two engines agree:</p>
 * <ul>
 *   <li>int, smallint, tinyint, varint, bigint -> INTEGER (whole numbers agree exactly).</li>
 *   <li>boolean -> INTEGER 0 or 1.</li>
 *   <li>float, double -> REAL, but only for values that a double represents exactly (small integers
 *       valued as doubles), so float formatting never diverges between the engines.</li>
 *   <li>text, ascii, varchar -> TEXT, with ASCII-only content so byte order and collation agree.</li>
 *   <li>blob -> BLOB, compared as a lowercase hex String.</li>
 *   <li>timestamp -> INTEGER epoch millis; date -> INTEGER days since epoch.</li>
 * </ul>
 *
 * <p>These types are excluded, each for one reason:</p>
 * <ul>
 *   <li>decimal: SQLite has no exact decimal type, so scale and rounding would diverge.</li>
 *   <li>duration: a duration is not ordered and not comparable, so no operation applies cleanly.</li>
 *   <li>uuid, timeuuid, inet: their sort order differs from any SQLite type, so ranges would diverge.</li>
 *   <li>list, set, map, tuple, UDT, counter: SQLite has no equivalent, so there is nothing to compare.</li>
 * </ul>
 *
 * <p>The operations, run per type only where the type supports them:</p>
 * <ul>
 *   <li>projection SELECT v; membership v IN (...); grouping GROUP BY v with COUNT(*); LIMIT n.</li>
 *   <li>equality v = ? for every type.</li>
 *   <li>range v &lt; ? and v &gt; ?, and arena ORDER BY v ASC and DESC, for the comparable types only.
 *       Boolean is not comparable here: it has only two values, so a sort has ties and no stable order.</li>
 *   <li>aggregates SUM, MIN, MAX, COUNT for the numeric types; AVG only for float and double, because
 *       CQL AVG of an integer column truncates to an integer while SQLite AVG returns a real.</li>
 * </ul>
 *
 * <p>Equality, range, membership, and grouping put v in the clustering key so Cassandra can restrict on
 * it natively, with no ALLOW FILTERING.  Projection, ORDER BY, aggregates, and LIMIT keep v as a regular
 * column, which is the shape the arena sort path needs.  A configurable burn (default 100K,
 * {@code cassandra.test.type_matrix_burn_rows}) aggregates one large partition to prove scale.</p>
 */
public class SelectTypeMatrixDifferentialTest extends CQLTester
{
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_TYPE_MATRIX_BURN_ROWS.getInt();

    // Small datasets on purpose: a full-partition scan must stay well under the coordinator read-size
    // guardrail, so the correctness loops use tens of rows, never thousands.
    private static final int SEEDS = 3;
    private static final int REG_ROWS = 40;   // distinct values in the regular-column table
    private static final int CLUS_BASE = 8;   // distinct clustering values, each repeated CLUS_DUPS times
    private static final int CLUS_DUPS = 3;

    @Before
    public void enableArena()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
    }

    @After
    public void resetArena()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.reset();
    }

    // --- The type x operation matrix ----------------------------------------------------------------

    @Test
    public void testTypeMatrix() throws Throwable
    {
        for (TypeCase tc : types())
        {
            for (int s = 0; s < SEEDS; s++)
            {
                long seed = (tc.name.hashCode() * 31L) + s + 1;
                regChecks(tc, seed);
                clusChecks(tc, seed);
                if (tc.numeric)
                    aggregateChecks(tc, seed);
            }
        }
    }

    // --- Burn (configurable, default 100K) ----------------------------------------------------------

    /**
     * Aggregates one large single partition of bigint values and compares the single-row result to
     * SQLite.  The aggregate returns one row regardless of size, so the scan stays under the read-size
     * guardrail while still touching every row.
     */
    @Test
    public void testDifferentialBurn() throws Throwable
    {
        String reg = createTable("CREATE TABLE %s (pk int, ck int, v bigint, PRIMARY KEY (pk, ck))");

        List<Object[]> rows = new ArrayList<>(BURN_ROWS);
        for (int i = 0; i < BURN_ROWS; i++)
            rows.add(new Object[]{ 1, i, (long) i });

        for (Object[] r : rows)
            execute("INSERT INTO " + fqn(reg) + " (pk, ck, v) VALUES (?, ?, ?)", r[0], r[1], r[2]);

        String aggSql = "SELECT SUM(v) AS s, MIN(v) AS mn, MAX(v) AS mx, COUNT(v) AS c"
                        + " FROM " + fqn(reg) + " WHERE pk = 1";

        List<String> expected;
        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE reg (pk INTEGER, ck INTEGER, v INTEGER, PRIMARY KEY (pk, ck))");
            oracle.insert("INSERT INTO reg (pk, ck, v) VALUES (?, ?, ?)", rows);
            expected = canonAll(oracle.query("SELECT SUM(v), MIN(v), MAX(v), COUNT(v) FROM reg",
                                             Col.BIGINT, Col.BIGINT, Col.BIGINT, Col.BIGINT));
        }

        List<String> actual = readAll(execute(aggSql),
                                      r -> r.getLong("s") + "|" + r.getLong("mn") + "|"
                                           + r.getLong("mx") + "|" + r.getLong("c"));
        assertEquals("burn aggregate", expected, actual);

        // Re-run so a profiler samples the aggregation path, not the one-time seeding.  No-op by default.
        int reps = CassandraRelevantProperties.TEST_PROFILE_QUERY_REPS.getInt();
        for (int i = 0; i < reps; i++)
            execute(aggSql);
    }

    // --- Per-shape checks ---------------------------------------------------------------------------

    /**
     * Seeds a regular-column table with distinct values and checks projection, LIMIT, and, for a
     * comparable type, the arena ORDER BY in both directions.
     */
    private void regChecks(TypeCase tc, long seed) throws Throwable
    {
        List<Val> vals = tc.gen(new Random(seed), REG_ROWS);

        String reg = createTable("CREATE TABLE %s (pk int, ck int, v " + tc.cqlType + ", PRIMARY KEY (pk, ck))");
        for (int i = 0; i < vals.size(); i++)
            execute("INSERT INTO " + fqn(reg) + " (pk, ck, v) VALUES (1, " + i + ", " + vals.get(i).cql + ")");

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE reg (pk INTEGER, ck INTEGER, v " + tc.sqliteType + ", PRIMARY KEY (pk, ck))");
            List<Object[]> rows = new ArrayList<>(vals.size());
            for (int i = 0; i < vals.size(); i++)
                rows.add(new Object[]{ 1, i, vals.get(i).bind });
            oracle.insert("INSERT INTO reg (pk, ck, v) VALUES (?, ?, ?)", rows);

            // projection: SELECT v (multiset, order does not matter)
            assertMultiset(tc.name + " projection",
                           canonAll(oracle.query("SELECT v FROM reg WHERE pk = 1", tc.col)),
                           readAll(execute("SELECT v FROM " + fqn(reg) + " WHERE pk = 1"), r -> tc.read(r, "v")));

            // LIMIT n: ordered by ck so both engines return the same deterministic prefix
            int limit = Math.min(10, vals.size());
            assertSequence(tc.name + " limit",
                           canonAll(oracle.query("SELECT v FROM reg WHERE pk = 1 ORDER BY ck LIMIT " + limit, tc.col)),
                           readAll(execute("SELECT v FROM " + fqn(reg) + " WHERE pk = 1 ORDER BY ck LIMIT " + limit),
                                   r -> tc.read(r, "v")));

            // arena ORDER BY v: distinct values remove any tie, so the sequences must match exactly
            if (tc.comparable)
            {
                for (String dir : new String[]{ "ASC", "DESC" })
                {
                    assertSequence(tc.name + " order by " + dir,
                                   canonAll(oracle.query("SELECT v FROM reg WHERE pk = 1 ORDER BY v " + dir, tc.col)),
                                   readAll(execute("SELECT v FROM " + fqn(reg) + " WHERE pk = 1 ORDER BY v " + dir),
                                           r -> tc.read(r, "v")));
                }
            }
        }
    }

    /**
     * Seeds a clustering-column table, each value repeated, and checks equality, membership, grouping,
     * and, for a comparable type, both range directions.
     */
    private void clusChecks(TypeCase tc, long seed) throws Throwable
    {
        List<Val> base = tc.gen(new Random(seed + 7919), CLUS_BASE);

        String clus = createTable("CREATE TABLE %s (pk int, v " + tc.cqlType + ", ck int, PRIMARY KEY (pk, v, ck))");
        List<Object[]> rows = new ArrayList<>();
        for (Val val : base)
            for (int ck = 0; ck < CLUS_DUPS; ck++)
            {
                execute("INSERT INTO " + fqn(clus) + " (pk, v, ck) VALUES (1, " + val.cql + ", " + ck + ")");
                rows.add(new Object[]{ 1, val.bind, ck });
            }

        Val eq = base.get(base.size() / 2);
        int inCount = Math.min(3, base.size());

        StringBuilder inCql = new StringBuilder();
        StringBuilder inSql = new StringBuilder();
        for (int i = 0; i < inCount; i++)
        {
            if (i > 0) { inCql.append(", "); inSql.append(", "); }
            inCql.append(base.get(i).cql);
            inSql.append(base.get(i).sqlLit);
        }

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE clus (pk INTEGER, v " + tc.sqliteType + ", ck INTEGER, PRIMARY KEY (pk, v, ck))");
            oracle.insert("INSERT INTO clus (pk, v, ck) VALUES (?, ?, ?)", rows);

            // equality: the set of ck that carry the pivot value
            assertMultiset(tc.name + " equality",
                           canonAll(oracle.query("SELECT ck FROM clus WHERE pk = 1 AND v = " + eq.sqlLit, Col.INT)),
                           readAll(execute("SELECT ck FROM " + fqn(clus) + " WHERE pk = 1 AND v = " + eq.cql),
                                   r -> canonInt(r, "ck")));

            // membership: v IN (...), returning value and ck
            assertMultiset(tc.name + " in",
                           canonAll(oracle.query("SELECT v, ck FROM clus WHERE pk = 1 AND v IN (" + inSql + ")", tc.col, Col.INT)),
                           readAll(execute("SELECT v, ck FROM " + fqn(clus) + " WHERE pk = 1 AND v IN (" + inCql + ")",
                                           new Object[0]),
                                   r -> tc.read(r, "v") + "|" + canonInt(r, "ck")));

            // grouping: GROUP BY v with COUNT(*)
            assertMultiset(tc.name + " group by",
                           canonAll(oracle.query("SELECT v, COUNT(*) FROM clus WHERE pk = 1 GROUP BY v", tc.col, Col.BIGINT)),
                           readAll(execute("SELECT v, COUNT(*) AS c FROM " + fqn(clus) + " WHERE pk = 1 GROUP BY pk, v"),
                                   r -> tc.read(r, "v") + "|" + r.getLong("c")));

            // range: v < pivot and v > pivot
            if (tc.comparable)
            {
                for (String op : new String[]{ "<", ">" })
                {
                    assertMultiset(tc.name + " range " + op,
                                   canonAll(oracle.query("SELECT v, ck FROM clus WHERE pk = 1 AND v " + op + " " + eq.sqlLit,
                                                         tc.col, Col.INT)),
                                   readAll(execute("SELECT v, ck FROM " + fqn(clus) + " WHERE pk = 1 AND v " + op + " " + eq.cql),
                                           r -> tc.read(r, "v") + "|" + canonInt(r, "ck")));
                }
            }
        }
    }

    /**
     * Seeds a regular-column table with the fixed values 1..6 and checks SUM, MIN, MAX, COUNT, and, for
     * a floating type, AVG.  The values are non-null, so no all-null group can make CQL and SQLite differ
     * on SUM, and their average (3.5) is exactly representable, so AVG never diverges.
     */
    private void aggregateChecks(TypeCase tc, long seed) throws Throwable
    {
        String reg = createTable("CREATE TABLE %s (pk int, ck int, v " + tc.cqlType + ", PRIMARY KEY (pk, ck))");
        List<Object[]> rows = new ArrayList<>();
        for (int i = 1; i <= 6; i++)
        {
            Val val = tc.mapper.map(i);
            execute("INSERT INTO " + fqn(reg) + " (pk, ck, v) VALUES (1, " + i + ", " + val.cql + ")");
            rows.add(new Object[]{ 1, i, val.bind });
        }

        String cassAgg = tc.floating
                         ? "SELECT SUM(v) AS s, MIN(v) AS mn, MAX(v) AS mx, COUNT(v) AS c, AVG(v) AS av"
                         : "SELECT SUM(v) AS s, MIN(v) AS mn, MAX(v) AS mx, COUNT(v) AS c";
        String sqlAgg = tc.floating
                        ? "SELECT SUM(v), MIN(v), MAX(v), COUNT(v), AVG(v) FROM reg"
                        : "SELECT SUM(v), MIN(v), MAX(v), COUNT(v) FROM reg";

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE reg (pk INTEGER, ck INTEGER, v " + tc.sqliteType + ", PRIMARY KEY (pk, ck))");
            oracle.insert("INSERT INTO reg (pk, ck, v) VALUES (?, ?, ?)", rows);

            List<String> expected = tc.floating
                                    ? canonAll(oracle.query(sqlAgg, tc.col, tc.col, tc.col, Col.BIGINT, Col.DOUBLE))
                                    : canonAll(oracle.query(sqlAgg, tc.col, tc.col, tc.col, Col.BIGINT));

            List<String> actual = readAll(execute(cassAgg + " FROM " + fqn(reg) + " WHERE pk = 1"),
                                          r -> tc.floating
                                               ? tc.read(r, "s") + "|" + tc.read(r, "mn") + "|" + tc.read(r, "mx")
                                                 + "|" + r.getLong("c") + "|" + tc.read(r, "av")
                                               : tc.read(r, "s") + "|" + tc.read(r, "mn") + "|" + tc.read(r, "mx")
                                                 + "|" + r.getLong("c"));
            assertEquals(tc.name + " aggregate", expected, actual);
        }
    }

    // --- Comparison helpers -------------------------------------------------------------------------

    private static void assertMultiset(String msg, List<String> expected, List<String> actual)
    {
        List<String> e = new ArrayList<>(expected);
        List<String> a = new ArrayList<>(actual);
        Collections.sort(e);
        Collections.sort(a);
        assertEquals(msg, e, a);
    }

    private static void assertSequence(String msg, List<String> expected, List<String> actual)
    {
        assertEquals(msg, expected, actual);
    }

    private interface RowFn
    {
        String apply(UntypedResultSet.Row r);
    }

    private static List<String> readAll(UntypedResultSet rs, RowFn fn)
    {
        List<String> out = new ArrayList<>();
        for (UntypedResultSet.Row r : rs)
            out.add(fn.apply(r));
        return out;
    }

    private static List<String> canonAll(List<Object[]> rows)
    {
        List<String> out = new ArrayList<>(rows.size());
        for (Object[] row : rows)
        {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < row.length; i++)
            {
                if (i > 0)
                    sb.append('|');
                sb.append(canon(row[i]));
            }
            out.add(sb.toString());
        }
        return out;
    }

    // Formats a boxed oracle value the same way the Cassandra reader formats its value.
    private static String canon(Object o)
    {
        return o == null ? "null" : String.valueOf(o);
    }

    private static String canonInt(UntypedResultSet.Row r, String col)
    {
        return r.has(col) ? String.valueOf(r.getInt(col)) : "null";
    }

    private String fqn(String table)
    {
        return keyspace() + '.' + table;
    }

    private static String toHex(byte[] bytes)
    {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes)
            sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
        return sb.toString();
    }

    // --- Type descriptors ---------------------------------------------------------------------------

    // One CQL literal, its SQLite predicate literal, and the Java object bound into the oracle insert.
    private static final class Val
    {
        final String cql;
        final String sqlLit;
        final Object bind;

        Val(String cql, String sqlLit, Object bind)
        {
            this.cql = cql;
            this.sqlLit = sqlLit;
            this.bind = bind;
        }
    }

    private interface IntToVal
    {
        Val map(int i);
    }

    private interface CassRead
    {
        String read(UntypedResultSet.Row r, String col);
    }

    // A scalar CQL type, how it maps to SQLite, and which operations it supports.
    private static final class TypeCase
    {
        final String name;
        final String cqlType;
        final String sqliteType;
        final Col col;
        final CassRead read;
        final boolean comparable; // supports range and ORDER BY
        final boolean numeric;    // supports SUM, MIN, MAX
        final boolean floating;   // additionally supports AVG
        final IntToVal mapper;
        final int lo;
        final int hi;

        TypeCase(String name, String cqlType, String sqliteType, Col col, CassRead read,
                 boolean comparable, boolean numeric, boolean floating, IntToVal mapper, int lo, int hi)
        {
            this.name = name;
            this.cqlType = cqlType;
            this.sqliteType = sqliteType;
            this.col = col;
            this.read = read;
            this.comparable = comparable;
            this.numeric = numeric;
            this.floating = floating;
            this.mapper = mapper;
            this.lo = lo;
            this.hi = hi;
        }

        String read(UntypedResultSet.Row r, String col)
        {
            return read.read(r, col);
        }

        // Returns up to n distinct values, drawn at random from the type's integer domain.
        List<Val> gen(Random rnd, int n)
        {
            List<Integer> pool = new ArrayList<>();
            for (int x = lo; x <= hi; x++)
                pool.add(x);
            Collections.shuffle(pool, rnd);
            int take = Math.min(n, pool.size());
            List<Val> out = new ArrayList<>(take);
            for (int i = 0; i < take; i++)
                out.add(mapper.map(pool.get(i)));
            return out;
        }
    }

    private static List<TypeCase> types()
    {
        List<TypeCase> list = new ArrayList<>();

        // int, smallint, tinyint, varint, bigint -> INTEGER
        list.add(new TypeCase("int", "int", "INTEGER", Col.INT,
                              (r, c) -> r.has(c) ? String.valueOf(r.getInt(c)) : "null",
                              true, true, false,
                              i -> new Val(Integer.toString(i), Integer.toString(i), i), -200, 200));
        list.add(new TypeCase("smallint", "smallint", "INTEGER", Col.INT,
                              (r, c) -> r.has(c) ? String.valueOf((int) r.getShort(c)) : "null",
                              true, true, false,
                              i -> new Val(Integer.toString(i), Integer.toString(i), i), -200, 200));
        list.add(new TypeCase("tinyint", "tinyint", "INTEGER", Col.INT,
                              (r, c) -> r.has(c) ? String.valueOf((int) r.getByte(c)) : "null",
                              true, true, false,
                              i -> new Val(Integer.toString(i), Integer.toString(i), i), -100, 100));
        list.add(new TypeCase("varint", "varint", "INTEGER", Col.BIGINT,
                              (r, c) -> r.has(c) ? IntegerType.instance.compose(r.getBytes(c)).toString() : "null",
                              true, true, false,
                              i -> new Val(Integer.toString(i), Integer.toString(i), (long) i), -200, 200));
        list.add(new TypeCase("bigint", "bigint", "INTEGER", Col.BIGINT,
                              (r, c) -> r.has(c) ? String.valueOf(r.getLong(c)) : "null",
                              true, true, false,
                              i -> new Val(Integer.toString(i), Integer.toString(i), (long) i), -200, 200));

        // boolean -> INTEGER 0/1; not comparable (only two values, so a sort has ties)
        list.add(new TypeCase("boolean", "boolean", "INTEGER", Col.BOOLEAN,
                              (r, c) -> r.has(c) ? String.valueOf(r.getBoolean(c)) : "null",
                              false, false, false,
                              i -> new Val(i == 0 ? "false" : "true", i == 0 ? "0" : "1", i), 0, 1));

        // float, double -> REAL, only exactly representable values (small integers valued as doubles)
        list.add(new TypeCase("double", "double", "REAL", Col.DOUBLE,
                              (r, c) -> r.has(c) ? String.valueOf(r.getDouble(c)) : "null",
                              true, true, true,
                              i -> new Val(String.valueOf((double) i), String.valueOf((double) i), (double) i), -200, 200));
        list.add(new TypeCase("float", "float", "REAL", Col.DOUBLE,
                              (r, c) -> r.has(c) ? String.valueOf((double) FloatType.instance.compose(r.getBytes(c))) : "null",
                              true, true, true,
                              i -> new Val(String.valueOf((double) i), String.valueOf((double) i), (double) i), -200, 200));

        // text, ascii, varchar -> TEXT (ASCII content, so byte order and collation agree)
        list.add(new TypeCase("text", "text", "TEXT", Col.TEXT,
                              (r, c) -> r.has(c) ? r.getString(c) : "null",
                              true, false, false,
                              i -> new Val("'k" + i + "'", "'k" + i + "'", "k" + i), 0, 400));
        list.add(new TypeCase("ascii", "ascii", "TEXT", Col.TEXT,
                              (r, c) -> r.has(c) ? r.getString(c) : "null",
                              true, false, false,
                              i -> new Val("'k" + i + "'", "'k" + i + "'", "k" + i), 0, 400));
        list.add(new TypeCase("varchar", "varchar", "TEXT", Col.TEXT,
                              (r, c) -> r.has(c) ? r.getString(c) : "null",
                              true, false, false,
                              i -> new Val("'k" + i + "'", "'k" + i + "'", "k" + i), 0, 400));

        // blob -> BLOB (unsigned byte order matches SQLite memcmp); compared as lowercase hex
        list.add(new TypeCase("blob", "blob", "BLOB", Col.BLOB,
                              (r, c) -> r.has(c) ? toHex(r.getByteArray(c)) : "null",
                              true, false, false,
                              SelectTypeMatrixDifferentialTest::blobVal, 0, 400));

        // timestamp -> INTEGER epoch millis; date -> INTEGER days since epoch
        list.add(new TypeCase("timestamp", "timestamp", "INTEGER", Col.BIGINT,
                              (r, c) -> r.has(c) ? String.valueOf(r.getTimestamp(c).getTime()) : "null",
                              true, false, false,
                              SelectTypeMatrixDifferentialTest::timestampVal, -200, 200));
        list.add(new TypeCase("date", "date", "INTEGER", Col.INT,
                              (r, c) -> r.has(c) ? String.valueOf(r.getDate(c).getDaysSinceEpoch()) : "null",
                              true, false, false,
                              SelectTypeMatrixDifferentialTest::dateVal, -200, 200));

        return list;
    }

    private static Val blobVal(int i)
    {
        byte[] b = { (byte) (i >> 24), (byte) (i >> 16), (byte) (i >> 8), (byte) i };
        String hex = toHex(b);
        return new Val("0x" + hex, "x'" + hex + "'", b);
    }

    private static Val timestampVal(int i)
    {
        long millis = 1_600_000_000_000L + i * 86_400_000L;
        return new Val(Long.toString(millis), Long.toString(millis), millis);
    }

    private static Val dateVal(int i)
    {
        int days = 18_000 + i;
        String iso = java.time.LocalDate.ofEpochDay(days).toString();
        return new Val("'" + iso + "'", Integer.toString(days), days);
    }
}
