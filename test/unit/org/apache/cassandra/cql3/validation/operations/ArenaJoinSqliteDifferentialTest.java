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

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.oracle.SqliteOracle;
import org.apache.cassandra.cql3.oracle.SqliteOracle.Col;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.IntegerType;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_MAX_ROWS;
import static org.junit.Assert.assertEquals;

/**
 * Differential oracle for the off-heap arena broadcast hash JOIN, with SQLite as the reference engine.
 *
 * <p>{@link ArenaJoinParityTest} proves the arena path matches the on-heap path.  This test goes one
 * step further: it proves the arena path matches an independent SQL engine.  It seeds identical rows
 * into Cassandra and into an in-memory SQLite database, runs the CQL join on the ARENA path (both the
 * join flag and the arena-join flag ON), runs the equivalent SQL join in SQLite, then compares the two
 * result sets as an order-insensitive multiset.  A bug that both a hand-written oracle and the join
 * shared cannot hide here, because SQLite is a mature, separate engine.</p>
 *
 * <p>The schema is a probe table {@code t1(id int PK, ref <K>, pval text)} and a build table
 * {@code t2(bid <K>, sub int, bval text, PRIMARY KEY (bid, sub))}, joined on {@code t1.ref = t2.bid}.
 * The output row is {@code (id, ref, pval, bid, sub, bval)}: the probe's selected columns, then the
 * build's {@code SELECT *} columns.  {@code ref} is nullable, so the INNER join drops null probe keys;
 * the {@code (bid, sub)} key lets many build rows share one {@code bid}, so fan-out is exercised.</p>
 *
 * <p>The key type {@code <K>} is swept across every SQLite-mappable type.  A join tests EQUALITY, not
 * ordering, so a type is usable here whenever its distinct values map one-to-one onto distinct SQLite
 * values.  That is a wider set than the ordered matrix in {@link SelectTypeMatrixDifferentialTest}:</p>
 * <ul>
 *   <li>int, smallint, tinyint -&gt; SQLite INTEGER.</li>
 *   <li>bigint, varint -&gt; SQLite INTEGER (values stay in the long range).</li>
 *   <li>timestamp -&gt; INTEGER epoch millis; date -&gt; INTEGER days since epoch.</li>
 *   <li>text -&gt; TEXT (ASCII content).</li>
 *   <li>blob -&gt; BLOB, compared as a lowercase hex String.</li>
 *   <li>uuid, inet -&gt; TEXT: each value stores its canonical string on BOTH sides, so equality
 *       partitions agree exactly.  The sort-order mismatch that excluded them from the ordered matrix
 *       does not apply to an equality join.</li>
 * </ul>
 *
 * <p>timeuuid is skipped.  Its equality-as-text mapping is identical to uuid's, so it would add no new
 * join-path coverage, only a second time-based generator; decimal, duration and the collection types
 * are skipped for the same reasons as in the ordered matrix (no clean SQLite equivalent).</p>
 *
 * <p>Datasets are deliberately small (tens of rows).  A full-table probe scan then stays well under the
 * coordinator read-size guardrail, and the arena- vs on-heap scale is already covered elsewhere.  The
 * join row cap is disabled so a small cross product is never clipped.</p>
 */
public class ArenaJoinSqliteDifferentialTest extends CQLTester
{
    // The generated Cassandra table names for the current run.
    private String t1;
    private String t2;

    @Before
    public void enableArenaJoin()
    {
        CQL_JOIN_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_JOIN_ENABLED.setBoolean(true);
        CQL_JOIN_MAX_ROWS.setInt(0); // disable the cap so a small cross product is never clipped
    }

    @After
    public void reset()
    {
        CQL_JOIN_ENABLED.reset();
        CASSANDRA_CQL_ARENA_JOIN_ENABLED.reset();
        CQL_JOIN_MAX_ROWS.reset();
    }

    // --- Type sweep ---------------------------------------------------------------------------------

    /**
     * Sweeps every SQLite-mappable key type across several seeds.  A tight key domain relative to the
     * row counts forces frequent collisions and fan-out, and a moderate null rate exercises the INNER
     * join dropping null probe keys.
     */
    @Test
    public void testKeyTypeSweep() throws Throwable
    {
        for (KeyType kt : keyTypes())
        {
            for (int s = 0; s < 3; s++)
            {
                long seed = (kt.name.hashCode() * 31L) + s + 1;
                List<String> expected = seedBothEngines(kt, seed, 60, 40, 12, 0.15);
                assertMultiset(kt.name + " sweep", expected, readJoin(kt));
            }
        }
    }

    // --- Fan-out and null shapes --------------------------------------------------------------------

    /**
     * Multi-row build keys: a small key domain with many build rows repeats build keys, so one probe key
     * matches many build rows.  This is the one-to-many and many-to-many fan-out shape.
     */
    @Test
    public void testMultiRowBuildKeyFanOut() throws Throwable
    {
        List<String> expected = seedBothEngines(intKey(), 500L, 30, 40, 5, 0.10);
        assertMultiset("fan-out", expected, readJoin(intKey()));
    }

    /**
     * Degenerate key domain of one: every non-null probe row matches every build row, the full cross
     * product.  This is the worst-case fan-out, and SQLite must still agree exactly.
     */
    @Test
    public void testSingleKeyCrossProduct() throws Throwable
    {
        List<String> expected = seedBothEngines(intKey(), 99L, 25, 20, 1, 0.10);
        assertMultiset("cross product", expected, readJoin(intKey()));
    }

    /**
     * High null rate on the probe side.  The build join key is a primary-key column, so it can never be
     * null; null-key dropping is exercised on the probe side here, and on both sides in
     * {@link #testNullKeysBothSides()}.
     */
    @Test
    public void testHighNullRateProbe() throws Throwable
    {
        List<String> expected = seedBothEngines(intKey(), 600L, 60, 40, 15, 0.50);
        assertMultiset("high null probe", expected, readJoin(intKey()));
    }

    /**
     * Null keys on BOTH sides.  Here the build join key is a regular (non-primary-key) column, so it can
     * be null too.  The INNER join drops any row whose key is null on either side, and SQLite agrees.
     */
    @Test
    public void testNullKeysBothSides() throws Throwable
    {
        List<String> expected = seedNullableBuild(700L, 60, 40, 15, 0.30);
        assertMultiset("null both sides", expected, readNullableBuildJoin());
    }

    // --- Empty sides --------------------------------------------------------------------------------

    /** Empty build side: the join produces no rows. */
    @Test
    public void testEmptyBuildSide() throws Throwable
    {
        List<String> expected = seedBothEngines(intKey(), 800L, 40, 0, 15, 0.10);
        assertEquals("empty build produces no rows", 0, expected.size());
        assertMultiset("empty build", expected, readJoin(intKey()));
    }

    /** Empty probe side: the join produces no rows. */
    @Test
    public void testEmptyProbeSide() throws Throwable
    {
        List<String> expected = seedBothEngines(intKey(), 900L, 0, 40, 15, 0.10);
        assertEquals("empty probe produces no rows", 0, expected.size());
        assertMultiset("empty probe", expected, readJoin(intKey()));
    }

    // --- Synthetic probe key ------------------------------------------------------------------------

    /**
     * Synthetic probe key: the probe key {@code ref} is NOT selected, so it rides the probe row as a
     * trailing non-serialized column and is sliced off before the output.  The output is then
     * {@code (id, pval, bid, sub, bval)}.
     */
    @Test
    public void testSyntheticProbeKey() throws Throwable
    {
        List<String> expected = seedSynthetic(1000L, 50, 40, 15, 0.15);
        assertMultiset("synthetic key", expected, readSyntheticJoin());
    }

    // --- Seeding ------------------------------------------------------------------------------------

    /**
     * Seeds probe and build tables with reproducible random rows, inserts the identical rows into
     * Cassandra and into a fresh SQLite oracle, and returns the canonical join output SQLite computes.
     * The Cassandra tables are left in place for the caller to query.
     */
    private List<String> seedBothEngines(KeyType kt, long seed, int probeCount, int buildCount,
                                         int keyDomain, double nullFraction) throws Throwable
    {
        t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, ref " + kt.cqlType + ", pval text)");
        t2 = createTable("CREATE TABLE %s (bid " + kt.cqlType + ", sub int, bval text, PRIMARY KEY (bid, sub))");

        Random rnd = new Random(seed);

        List<Object[]> probe = new ArrayList<>(probeCount);
        for (int id = 0; id < probeCount; id++)
        {
            boolean isNull = rnd.nextDouble() < nullFraction;
            KeyVal ref = isNull ? null : kt.gen(rnd.nextInt(keyDomain));
            String cql = ref == null ? "null" : ref.cql;
            execute("INSERT INTO " + fqn(t1) + " (id, ref, pval) VALUES (" + id + ", " + cql + ", '" + "p" + id + "')");
            probe.add(new Object[]{ id, ref == null ? null : ref.bind, "p" + id });
        }

        List<Object[]> build = new ArrayList<>(buildCount);
        for (int sub = 0; sub < buildCount; sub++)
        {
            KeyVal bid = kt.gen(rnd.nextInt(keyDomain));
            execute("INSERT INTO " + fqn(t2) + " (bid, sub, bval) VALUES (" + bid.cql + ", " + sub + ", '" + "b" + sub + "')");
            build.add(new Object[]{ bid.bind, sub, "b" + sub });
        }

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t1 (id INTEGER PRIMARY KEY, ref " + kt.sqliteType + ", pval TEXT)");
            oracle.ddl("CREATE TABLE t2 (bid " + kt.sqliteType + ", sub INTEGER, bval TEXT, PRIMARY KEY (bid, sub))");
            oracle.insert("INSERT INTO t1 (id, ref, pval) VALUES (?, ?, ?)", probe);
            oracle.insert("INSERT INTO t2 (bid, sub, bval) VALUES (?, ?, ?)", build);
            return canonAll(oracle.query("SELECT t1.id, t1.ref, t1.pval, t2.bid, t2.sub, t2.bval"
                                         + " FROM t1 JOIN t2 ON t1.ref = t2.bid",
                                         Col.INT, kt.col, Col.TEXT, kt.col, Col.INT, Col.TEXT));
        }
    }

    /**
     * Seeds for the synthetic-key shape: identical to {@link #seedBothEngines} with the int key, but the
     * SQLite query omits {@code ref}, matching a CQL query that does not select the join key.
     */
    private List<String> seedSynthetic(long seed, int probeCount, int buildCount,
                                       int keyDomain, double nullFraction) throws Throwable
    {
        KeyType kt = intKey();
        t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, ref " + kt.cqlType + ", pval text)");
        t2 = createTable("CREATE TABLE %s (bid " + kt.cqlType + ", sub int, bval text, PRIMARY KEY (bid, sub))");

        Random rnd = new Random(seed);

        List<Object[]> probe = new ArrayList<>(probeCount);
        for (int id = 0; id < probeCount; id++)
        {
            boolean isNull = rnd.nextDouble() < nullFraction;
            KeyVal ref = isNull ? null : kt.gen(rnd.nextInt(keyDomain));
            String cql = ref == null ? "null" : ref.cql;
            execute("INSERT INTO " + fqn(t1) + " (id, ref, pval) VALUES (" + id + ", " + cql + ", '" + "p" + id + "')");
            probe.add(new Object[]{ id, ref == null ? null : ref.bind, "p" + id });
        }

        List<Object[]> build = new ArrayList<>(buildCount);
        for (int sub = 0; sub < buildCount; sub++)
        {
            KeyVal bid = kt.gen(rnd.nextInt(keyDomain));
            execute("INSERT INTO " + fqn(t2) + " (bid, sub, bval) VALUES (" + bid.cql + ", " + sub + ", '" + "b" + sub + "')");
            build.add(new Object[]{ bid.bind, sub, "b" + sub });
        }

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t1 (id INTEGER PRIMARY KEY, ref INTEGER, pval TEXT)");
            oracle.ddl("CREATE TABLE t2 (bid INTEGER, sub INTEGER, bval TEXT, PRIMARY KEY (bid, sub))");
            oracle.insert("INSERT INTO t1 (id, ref, pval) VALUES (?, ?, ?)", probe);
            oracle.insert("INSERT INTO t2 (bid, sub, bval) VALUES (?, ?, ?)", build);
            // ref is NOT selected, matching the CQL query that omits the join key.
            return canonAll(oracle.query("SELECT t1.id, t1.pval, t2.bid, t2.sub, t2.bval"
                                         + " FROM t1 JOIN t2 ON t1.ref = t2.bid",
                                         Col.INT, Col.TEXT, Col.INT, Col.INT, Col.TEXT));
        }
    }

    /**
     * Seeds for the both-sides-null shape.  The build join key {@code bkey} is a regular column, not part
     * of the primary key, so it can be null on the build side too.  The output row is
     * {@code (id, ref, pval, bpk, bsub, bkey, bval)}.
     */
    private List<String> seedNullableBuild(long seed, int probeCount, int buildCount,
                                           int keyDomain, double nullFraction) throws Throwable
    {
        t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, pval text)");
        t2 = createTable("CREATE TABLE %s (bpk int, bsub int, bkey int, bval text, PRIMARY KEY (bpk, bsub))");

        Random rnd = new Random(seed);

        List<Object[]> probe = new ArrayList<>(probeCount);
        for (int id = 0; id < probeCount; id++)
        {
            Integer ref = rnd.nextDouble() < nullFraction ? null : rnd.nextInt(keyDomain);
            execute("INSERT INTO " + fqn(t1) + " (id, ref, pval) VALUES (" + id + ", "
                    + (ref == null ? "null" : ref) + ", '" + "p" + id + "')");
            probe.add(new Object[]{ id, ref, "p" + id });
        }

        List<Object[]> build = new ArrayList<>(buildCount);
        for (int sub = 0; sub < buildCount; sub++)
        {
            Integer bkey = rnd.nextDouble() < nullFraction ? null : rnd.nextInt(keyDomain);
            execute("INSERT INTO " + fqn(t2) + " (bpk, bsub, bkey, bval) VALUES (0, " + sub + ", "
                    + (bkey == null ? "null" : bkey) + ", '" + "b" + sub + "')");
            build.add(new Object[]{ 0, sub, bkey, "b" + sub });
        }

        try (SqliteOracle oracle = new SqliteOracle())
        {
            oracle.ddl("CREATE TABLE t1 (id INTEGER PRIMARY KEY, ref INTEGER, pval TEXT)");
            oracle.ddl("CREATE TABLE t2 (bpk INTEGER, bsub INTEGER, bkey INTEGER, bval TEXT, PRIMARY KEY (bpk, bsub))");
            oracle.insert("INSERT INTO t1 (id, ref, pval) VALUES (?, ?, ?)", probe);
            oracle.insert("INSERT INTO t2 (bpk, bsub, bkey, bval) VALUES (?, ?, ?, ?)", build);
            return canonAll(oracle.query("SELECT t1.id, t1.ref, t1.pval, t2.bpk, t2.bsub, t2.bkey, t2.bval"
                                         + " FROM t1 JOIN t2 ON t1.ref = t2.bkey",
                                         Col.INT, Col.INT, Col.TEXT, Col.INT, Col.INT, Col.INT, Col.TEXT));
        }
    }

    // --- Reading the Cassandra join -----------------------------------------------------------------

    /** Runs the standard join on Cassandra and returns each output row as a canonical String. */
    private List<String> readJoin(KeyType kt) throws Throwable
    {
        String query = "SELECT id, ref, pval FROM " + fqn(t1) + " JOIN " + fqn(t2)
                       + " ON " + t1 + ".ref = " + t2 + ".bid";
        List<String> out = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(query))
            out.add(canon(r.getInt("id")) + '|' + kt.read(r, "ref") + '|' + canon(r.getString("pval"))
                    + '|' + kt.read(r, "bid") + '|' + canon(r.getInt("sub")) + '|' + canon(r.getString("bval")));
        return out;
    }

    /** Runs the synthetic-key join (ref not selected) and returns each output row as a canonical String. */
    private List<String> readSyntheticJoin() throws Throwable
    {
        String query = "SELECT id, pval FROM " + fqn(t1) + " JOIN " + fqn(t2)
                       + " ON " + t1 + ".ref = " + t2 + ".bid";
        List<String> out = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(query))
            out.add(canon(r.getInt("id")) + '|' + canon(r.getString("pval"))
                    + '|' + canon(r.getInt("bid")) + '|' + canon(r.getInt("sub")) + '|' + canon(r.getString("bval")));
        return out;
    }

    /** Runs the nullable-build join and returns each output row as a canonical String. */
    private List<String> readNullableBuildJoin() throws Throwable
    {
        String query = "SELECT id, ref, pval FROM " + fqn(t1) + " JOIN " + fqn(t2)
                       + " ON " + t1 + ".ref = " + t2 + ".bkey";
        List<String> out = new ArrayList<>();
        for (UntypedResultSet.Row r : execute(query))
            out.add(canon(r.getInt("id")) + '|' + canon(r.getInt("ref")) + '|' + canon(r.getString("pval"))
                    + '|' + canon(r.getInt("bpk")) + '|' + canon(r.getInt("bsub"))
                    + '|' + canon(r.getInt("bkey")) + '|' + canon(r.getString("bval")));
        return out;
    }

    // --- Comparison helpers -------------------------------------------------------------------------

    private static void assertMultiset(String msg, List<String> expected, List<String> actual)
    {
        List<String> e = new ArrayList<>(expected);
        List<String> a = new ArrayList<>(actual);
        Collections.sort(e);
        Collections.sort(a);
        assertEquals(msg + " row count", e.size(), a.size());
        assertEquals(msg + " multiset", e, a);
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

    private static String canon(Object o)
    {
        return o == null ? "null" : String.valueOf(o);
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

    // --- Key type descriptors -----------------------------------------------------------------------

    // One key value: its CQL literal, and the Java object bound into the SQLite oracle insert.
    private static final class KeyVal
    {
        final String cql;
        final Object bind;

        KeyVal(String cql, Object bind)
        {
            this.cql = cql;
            this.bind = bind;
        }
    }

    private interface KeyGen
    {
        KeyVal gen(int v);
    }

    private interface KeyRead
    {
        String read(UntypedResultSet.Row r, String col);
    }

    // A join-key CQL type, its SQLite storage type, the oracle decoder for it, a generator that maps a
    // domain index to a value, and a reader that renders a Cassandra result value the same way canon does.
    private static final class KeyType
    {
        final String name;
        final String cqlType;
        final String sqliteType;
        final Col col;
        final KeyGen gen;
        final KeyRead read;

        KeyType(String name, String cqlType, String sqliteType, Col col, KeyGen gen, KeyRead read)
        {
            this.name = name;
            this.cqlType = cqlType;
            this.sqliteType = sqliteType;
            this.col = col;
            this.gen = gen;
            this.read = read;
        }

        KeyVal gen(int v)
        {
            return gen.gen(v);
        }

        String read(UntypedResultSet.Row r, String col)
        {
            return read.read(r, col);
        }
    }

    private static KeyType intKey()
    {
        return new KeyType("int", "int", "INTEGER", Col.INT,
                           v -> new KeyVal(Integer.toString(v), v),
                           (r, c) -> canon(r.has(c) ? r.getInt(c) : null));
    }

    private static List<KeyType> keyTypes()
    {
        List<KeyType> list = new ArrayList<>();

        // int, smallint, tinyint, bigint, varint -> INTEGER
        list.add(intKey());
        list.add(new KeyType("smallint", "smallint", "INTEGER", Col.INT,
                             v -> new KeyVal(Integer.toString(v), v),
                             (r, c) -> canon(r.has(c) ? (int) r.getShort(c) : null)));
        list.add(new KeyType("tinyint", "tinyint", "INTEGER", Col.INT,
                             v -> new KeyVal(Integer.toString(v), v),
                             (r, c) -> canon(r.has(c) ? (int) r.getByte(c) : null)));
        list.add(new KeyType("bigint", "bigint", "INTEGER", Col.BIGINT,
                             v -> new KeyVal(Integer.toString(v), (long) v),
                             (r, c) -> canon(r.has(c) ? r.getLong(c) : null)));
        list.add(new KeyType("varint", "varint", "INTEGER", Col.BIGINT,
                             v -> new KeyVal(Integer.toString(v), (long) v),
                             (r, c) -> r.has(c) ? IntegerType.instance.compose(r.getBytes(c)).toString() : "null"));

        // timestamp -> INTEGER epoch millis; date -> INTEGER days since epoch
        list.add(new KeyType("timestamp", "timestamp", "INTEGER", Col.BIGINT,
                             v -> { long millis = 1_600_000_000_000L + v * 86_400_000L;
                                    return new KeyVal(Long.toString(millis), millis); },
                             (r, c) -> canon(r.has(c) ? r.getTimestamp(c).getTime() : null)));
        list.add(new KeyType("date", "date", "INTEGER", Col.INT,
                             v -> { int days = 18_000 + v;
                                    return new KeyVal("'" + LocalDate.ofEpochDay(days) + "'", days); },
                             (r, c) -> canon(r.has(c) ? r.getDate(c).getDaysSinceEpoch() : null)));

        // text -> TEXT (ASCII content)
        list.add(new KeyType("text", "text", "TEXT", Col.TEXT,
                             v -> new KeyVal("'k" + v + "'", "k" + v),
                             (r, c) -> canon(r.has(c) ? r.getString(c) : null)));

        // blob -> BLOB, compared as lowercase hex
        list.add(new KeyType("blob", "blob", "BLOB", Col.BLOB,
                             v -> { byte[] b = { (byte) (v >> 24), (byte) (v >> 16), (byte) (v >> 8), (byte) v };
                                    return new KeyVal("0x" + toHex(b), b); },
                             (r, c) -> r.has(c) ? toHex(r.getByteArray(c)) : "null"));

        // uuid, inet -> TEXT: store the canonical string on both sides, so equality partitions agree
        list.add(new KeyType("uuid", "uuid", "TEXT", Col.TEXT,
                             v -> { String u = new UUID(v, v).toString();
                                    return new KeyVal(u, u); },
                             (r, c) -> canon(r.has(c) ? r.getUUID(c).toString() : null)));
        list.add(new KeyType("inet", "inet", "TEXT", Col.TEXT,
                             v -> { String a = "127.0.0." + v;
                                    return new KeyVal("'" + a + "'", a); },
                             (r, c) -> r.has(c)
                                       ? InetAddressType.instance.compose(r.getBytes(c)).getHostAddress()
                                       : "null"));

        return list;
    }
}
