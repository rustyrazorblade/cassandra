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

package org.apache.cassandra.flight;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The bulk read DoGet against the CQL read of the same statement at CL ONE on the iterator path
 * ({@link BulkReadTesting#reference}), at the same {@code nowInSec}, on seeded random data and
 * statements: every row and value must be the same, in the same order.
 *
 * <p>The table has every mapped type, static columns, frozen and non-frozen collections and UDTs.
 * The data has short TTLs that expire between the reads, cell, collection element, row, range and
 * partition deletions, static-only partitions and empty values of fixed-width types, across several
 * sstables and the memtable.  Statements select random columns, token(...), WRITETIME and TTL, over
 * random token ranges, with random filters on partition key, clustering, static and regular columns,
 * LIMIT and PER PARTITION LIMIT; each reads with random batch sizes, and with a yield after every
 * partition or at the defaults.
 *
 * <p>Properties: {@code cassandra.test.bulk_read_trials} (default {@value #DEFAULT_TRIALS}),
 * {@code cassandra.test.bulk_read_seed} (default: the clock, logged).
 */
@RunWith(Parameterized.class)
public class BulkReadDifferentialTest extends CQLTester
{
    private static final Logger logger = LoggerFactory.getLogger(BulkReadDifferentialTest.class);

    private static final int DEFAULT_TRIALS = 8;
    private static final int TRIALS = Integer.getInteger("cassandra.test.bulk_read_trials", DEFAULT_TRIALS); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    private static final int SHORT_TTL = 50;
    private static final long WAIT_SECONDS = 60;

    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return Arrays.asList(new Object[][]{ { "big" }, { "bti" } });
    }

    private static FlightSqlService service;
    private static FlightTestClient flight;
    private static BulkReadClient client;

    private SSTableFormat<?, ?> originalFormat;
    private long originalBatchSize;
    private long originalYieldBytes;
    private long originalYieldMillis;

    @BeforeClass
    public static void startFlight() throws Exception
    {
        requireAuthentication();
        requireNetwork();
        DatabaseDescriptor.setFlightSqlPort(FlightTestClient.freePort());
        service = FlightSqlService.start(null);
        flight = FlightTestClient.plain(service.port());
        client = new BulkReadClient(flight, superuser());
    }

    @AfterClass
    public static void stopFlight() throws Exception
    {
        CassandraBackend.nowInSec = FBUtilities::nowInSeconds;
        flight.close();
        service.stop();
    }

    private static CallOption superuser(String... extra)
    {
        return FlightTestClient.headers("cassandra", "cassandra", extra);
    }

    @Before
    public void pinFormat()
    {
        useSuperUser();
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        originalBatchSize = DatabaseDescriptor.getBulkReadBatchSize();
        originalYieldBytes = DatabaseDescriptor.getBulkReadYieldBytes();
        originalYieldMillis = DatabaseDescriptor.getBulkReadYieldIntervalMillis();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
        DatabaseDescriptor.setBulkReadBatchSize(originalBatchSize);
        DatabaseDescriptor.setBulkReadYieldBytes(originalYieldBytes);
        DatabaseDescriptor.setBulkReadYieldIntervalMillis(originalYieldMillis);
        CassandraBackend.nowInSec = FBUtilities::nowInSeconds;
    }

    // ---------------------------------------------------------------- the random table

    /** The regular columns, with their CQL types; each has a literal generator below. */
    private static final String[][] REGULARS = {
        { "a", "ascii" }, { "bi", "bigint" }, { "bl", "blob" }, { "bo", "boolean" }, { "d", "date" }, { "dc", "decimal" },
        { "db", "double" }, { "du", "duration" }, { "f", "float" }, { "ip", "inet" }, { "i", "int" }, { "si", "smallint" },
        { "t", "text" }, { "tm", "time" }, { "ts", "timestamp" }, { "tu", "timeuuid" }, { "ti", "tinyint" }, { "u", "uuid" },
        { "vi", "varint" }, { "vec", "vector<float, 3>" },
        { "l", "list<int>" }, { "st", "set<text>" }, { "m", "map<text, int>" }, { "un", "%udt%" },
        { "fl", "frozen<list<int>>" }, { "fm", "frozen<map<int, text>>" }, { "tp", "frozen<tuple<int, text>>" }, { "fu", "frozen<%udt%>" },
    };

    private String createRandomTable(Random r)
    {
        String udt = createType("CREATE TYPE IF NOT EXISTS %s (x int, y text)");
        StringBuilder columns = new StringBuilder();
        for (String[] c : REGULARS)
            columns.append(c[0]).append(' ').append(c[1].replace("%udt%", udt)).append(", ");
        boolean purgeable = r.nextInt(3) == 0;
        String table = createTable("CREATE TABLE %s (k1 int, k2 text, c1 int, c2 text, s int static, ss set<int> static, " + columns
                                   + "PRIMARY KEY ((k1, k2), c1, c2)) WITH CLUSTERING ORDER BY (c1 ASC, c2 DESC)"
                                   + " AND gc_grace_seconds = " + (purgeable ? 0 : 864000));
        getCurrentColumnFamilyStore().disableAutoCompaction();
        return table;
    }

    private static String literal(String type, Random r)
    {
        switch (type)
        {
            case "ascii": return "'a" + r.nextInt(5) + '\'';
            case "bigint": return r.nextInt(8) == 0 ? "blobAsBigint(0x)" : Long.toString(r.nextLong());
            case "blob": return "0x" + hex(r, r.nextInt(5));
            case "boolean": return Boolean.toString(r.nextBoolean());
            case "date": return String.format("'20%02d-%02d-%02d'", r.nextInt(30), 1 + r.nextInt(12), 1 + r.nextInt(28));
            case "decimal": return new java.math.BigDecimal(BigInteger.valueOf(r.nextLong()), r.nextInt(20) - 5).toString();
            case "double": return r.nextInt(8) == 0 ? "blobAsDouble(0x)" : Double.toString(r.nextGaussian() * 1e6);
            case "duration": return (1 + r.nextInt(20)) + "mo" + r.nextInt(30) + "d" + r.nextInt(100000) + "ns";
            case "float": return Float.toString((float) r.nextGaussian());
            case "inet": return r.nextBoolean() ? "'10.0.0." + r.nextInt(256) + '\'' : "'::" + Integer.toHexString(r.nextInt(65536)) + '\'';
            case "int": return r.nextInt(8) == 0 ? "blobAsInt(0x)" : Integer.toString(r.nextInt(40) - 10);
            case "smallint": return Short.toString((short) r.nextInt());
            case "text": return "'x" + r.nextInt(8) + '\'';
            case "time": return String.format("'%02d:%02d:%02d.%09d'", r.nextInt(24), r.nextInt(60), r.nextInt(60), r.nextInt(1_000_000_000));
            case "timestamp": return Long.toString(r.nextLong() % 4_000_000_000_000L);
            case "timeuuid": return TimeUUID.Generator.nextTimeUUID().toString();
            case "tinyint": return Byte.toString((byte) r.nextInt());
            case "uuid": return new UUID(r.nextLong(), r.nextLong()).toString();
            case "varint": return new BigInteger(1 + r.nextInt(90), r).multiply(BigInteger.valueOf(r.nextBoolean() ? 1 : -1)).toString();
            case "vector<float, 3>": return "[" + (float) r.nextGaussian() + ", " + (float) r.nextGaussian() + ", " + (float) r.nextGaussian() + ']';
            case "list<int>":
            case "frozen<list<int>>": return "[" + r.nextInt(9) + ", " + r.nextInt(9) + ']';
            case "set<text>": return "{'e" + r.nextInt(5) + "', 'e" + r.nextInt(5) + "'}";
            case "map<text, int>": return "{'k" + r.nextInt(4) + "': " + r.nextInt(9) + ", 'k" + r.nextInt(4) + "': " + r.nextInt(9) + '}';
            case "frozen<map<int, text>>": return "{" + r.nextInt(9) + ": 'w" + r.nextInt(9) + "'}";
            case "frozen<tuple<int, text>>": return "(" + r.nextInt(9) + ", 'q" + r.nextInt(3) + "')";
            default:
                // a UDT, frozen or not; a field may be left out
                return r.nextBoolean() ? "{x: " + r.nextInt(9) + ", y: 'z" + r.nextInt(3) + "'}" : "{x: " + r.nextInt(9) + '}';
        }
    }

    private static String hex(Random r, int bytes)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < bytes; i++)
            sb.append(String.format("%02x", r.nextInt(256)));
        return sb.toString();
    }

    private static String key(int p)
    {
        return (p % 7) + ", 'p" + (p % 3) + '\'';
    }

    private static String keyWhere(int p)
    {
        return "k1 = " + (p % 7) + " AND k2 = 'p" + (p % 3) + '\'';
    }

    private void writeRandom(Random r, int partitions, int operations, int flushes) throws Throwable
    {
        int flushEvery = Math.max(1, operations / (flushes + 1));
        for (int op = 0; op < operations; op++)
        {
            int p = r.nextInt(partitions);
            int c1 = r.nextInt(10);
            String c2 = "'b" + r.nextInt(3) + '\'';
            String ttl = r.nextInt(5) == 0 ? " USING TTL " + SHORT_TTL : r.nextInt(10) == 0 ? " USING TTL 100000" : "";
            int kind = r.nextInt(100);
            if (kind < 45)
            {
                StringBuilder names = new StringBuilder("k1, k2, c1, c2");
                StringBuilder values = new StringBuilder(key(p) + ", " + c1 + ", " + c2);
                for (String[] c : REGULARS)
                {
                    if (r.nextInt(3) != 0)
                        continue;
                    names.append(", ").append(c[0]);
                    values.append(", ").append(literal(c[1], r));
                }
                if (r.nextInt(4) == 0)
                {
                    names.append(", s");
                    values.append(", ").append(r.nextInt(8));
                }
                execute("INSERT INTO %s (" + names + ") VALUES (" + values + ')' + ttl);
            }
            else if (kind < 55)
            {
                String[] c = REGULARS[r.nextInt(REGULARS.length)];
                execute("UPDATE %s" + ttl + " SET " + c[0] + " = " + literal(c[1], r) + " WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2);
            }
            else if (kind < 62)
            {
                switch (r.nextInt(4))
                {
                    case 0: execute("UPDATE %s" + ttl + " SET l = l + [" + r.nextInt(9) + "] WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2); break;
                    case 1: execute("UPDATE %s" + ttl + " SET st = st + {'e" + r.nextInt(6) + "'} WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2); break;
                    case 2: execute("UPDATE %s" + ttl + " SET m['k" + r.nextInt(4) + "'] = " + r.nextInt(9) + " WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2); break;
                    default: execute("UPDATE %s" + ttl + " SET un.y = 'z" + r.nextInt(3) + "' WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2);
                }
            }
            else if (kind < 70)
            {
                // static only: these partitions may have no row
                if (r.nextBoolean())
                    execute("INSERT INTO %s (k1, k2, s) VALUES (" + key(p) + ", " + r.nextInt(8) + ')' + ttl);
                else
                    execute("UPDATE %s" + ttl + " SET ss = ss + {" + r.nextInt(5) + "} WHERE " + keyWhere(p));
            }
            else if (kind < 76)
            {
                String[] c = REGULARS[r.nextInt(REGULARS.length)];
                execute("DELETE " + c[0] + " FROM %s WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2);
            }
            else if (kind < 80)
            {
                execute("DELETE m['k" + r.nextInt(4) + "'] FROM %s WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2);
            }
            else if (kind < 88)
            {
                execute("DELETE FROM %s WHERE " + keyWhere(p) + " AND c1 = " + c1 + " AND c2 = " + c2);
            }
            else if (kind < 94)
            {
                execute("DELETE FROM %s WHERE " + keyWhere(p) + " AND c1 " + (r.nextBoolean() ? "> " : "<= ") + c1);
            }
            else if (kind < 96)
            {
                execute("DELETE FROM %s WHERE " + keyWhere(p));
            }
            else
            {
                execute("DELETE s FROM %s WHERE " + keyWhere(p));
            }
            if (op % flushEvery == flushEvery - 1)
                flush();
        }
    }

    // ---------------------------------------------------------------- random statements

    private static final String[] FILTERS = {
        "k2 = 'p1'", "k1 = 3", "k1 > 2", "c1 = 3", "c1 > 5", "c1 <= 4", "c1 IN (1, 4, 9)", "c2 = 'b1'",
        "s = 2", "s > 3", "i > 0", "i = 5", "i <= 3", "t = 'x3'", "t > 'x5'", "a = 'a1'", "bo = true",
        "fl = [1, 2]", "tp = (1, 'q1')",
    };

    /** A random statement, as the bulk reader gets it, with its bind values. */
    private static final class Statement
    {
        final String sql;
        final List<ByteBuffer> values = new ArrayList<>();
        final List<AbstractType<?>> types = new ArrayList<>();

        Statement(String sql)
        {
            this.sql = sql;
        }
    }

    private Statement randomStatement(Random r)
    {
        StringBuilder select = new StringBuilder();
        if (r.nextInt(4) == 0)
        {
            select.append('*');
        }
        else
        {
            List<String> items = new ArrayList<>(List.of("k1", "k2", "c1", "c2", "s", "ss"));
            for (String[] c : REGULARS)
                items.add(c[0]);
            items.add("token(k1, k2)");
            items.add("writetime(i)");
            items.add("ttl(t)");
            items.add("writetime(s)");
            items.add("ttl(fu)");
            java.util.Collections.shuffle(items, r);
            int n = 1 + r.nextInt(8);
            for (int i = 0; i < n; i++)
                select.append(i == 0 ? "" : ", ").append(items.get(i));
        }
        StringBuilder where = new StringBuilder(" WHERE token(k1, k2) > ? AND token(k1, k2) <= ?");
        int filters = r.nextInt(3);
        for (int i = 0; i < filters; i++)
            where.append(" AND ").append(FILTERS[r.nextInt(FILTERS.length)]);
        boolean boundFilter = r.nextInt(4) == 0;
        if (boundFilter)
            where.append(" AND i >= ?");
        String tail = "";
        if (r.nextInt(4) == 0)
            tail += " PER PARTITION LIMIT " + (1 + r.nextInt(3));
        if (r.nextInt(3) == 0)
            tail += " LIMIT " + (1 + r.nextInt(40));
        Statement statement = new Statement("SELECT " + select + " FROM " + KEYSPACE + '.' + currentTable() + where + tail);
        long start, end;
        switch (r.nextInt(3))
        {
            case 0:
                start = Long.MIN_VALUE;
                end = Long.MAX_VALUE;
                break;
            default:
                long a = r.nextLong(), b = r.nextLong();
                start = Math.min(a, b);
                end = Math.max(a, b);
        }
        statement.values.add(LongType.instance.decompose(start));
        statement.types.add(LongType.instance);
        statement.values.add(LongType.instance.decompose(end));
        statement.types.add(LongType.instance);
        if (boundFilter)
        {
            statement.values.add(Int32Type.instance.decompose(r.nextInt(10)));
            statement.types.add(Int32Type.instance);
        }
        return statement;
    }

    // ---------------------------------------------------------------- tests

    @Test
    public void randomStatementsMatchCql() throws Throwable
    {
        long master = Long.getLong("cassandra.test.bulk_read_seed", System.currentTimeMillis()); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        logger.info("{} format={} master seed = {}L, trials = {}", getClass().getSimpleName(), format, master, TRIALS);
        Random seeds = new Random(master);
        for (int trial = 0; trial < TRIALS; trial++)
        {
            long seed = seeds.nextLong();
            try
            {
                trial(seed);
            }
            catch (Throwable t)
            {
                throw new AssertionError("trial " + trial + " failed, seed " + seed + "L (master " + master + "L)", t);
            }
        }
    }

    private void trial(long seed) throws Throwable
    {
        Random r = new Random(seed);
        createRandomTable(r);
        long writeNow = FBUtilities.nowInSeconds();
        writeRandom(r, 10 + r.nextInt(40), 200 + r.nextInt(500), 1 + r.nextInt(3));
        int compared = 0, withRows = 0, rejected = 0;
        for (long nowInSec : new long[]{ writeNow + 1, writeNow + SHORT_TTL + 100 })
        {
            CassandraBackend.nowInSec = () -> nowInSec;
            for (int q = 0; q < 25; q++)
            {
                Statement statement = randomStatement(r);
                DatabaseDescriptor.setBulkReadBatchSize(r.nextBoolean() ? 1 + r.nextInt(2000) : 8 << 20);
                boolean yieldEveryPartition = r.nextBoolean();
                DatabaseDescriptor.setBulkReadYieldBytes(yieldEveryPartition ? 1 : 64 << 20);
                DatabaseDescriptor.setBulkReadYieldIntervalMillis(yieldEveryPartition ? 0 : 1000);
                BulkReadTesting.Reference expected;
                try
                {
                    expected = BulkReadTesting.reference(statement.sql, statement.values, nowInSec);
                }
                catch (org.apache.cassandra.exceptions.InvalidRequestException e)
                {
                    // CQL does not serve it; neither does the bulk reader
                    assertUnsupported(() -> client.read(statement.sql, List.of(), statement.values, statement.types));
                    rejected++;
                    continue;
                }
                BulkReadClient.Split actual = client.read(statement.sql, expected.types, statement.values, statement.types);
                BulkReadTesting.assertRowsEqual(statement.sql + " at nowInSec " + nowInSec, expected.types, expected.rows, actual.rows);
                assertBatchMetadata(statement.sql, actual);
                compared++;
                if (!expected.rows.isEmpty())
                    withRows++;
            }
        }
        logger.info("seed {}L: {} statements compared ({} with rows), {} rejected by CQL and the bulk reader", seed, compared, withRows, rejected);
        assertThat(withRows).as("statements that returned rows").isPositive();
    }

    /**
     * Each batch: {@code complete_rows} at most its rows, the last complete partition named only when one
     * ended in it, and the final batch names the last partition and counts every row as complete.
     */
    private static void assertBatchMetadata(String sql, BulkReadClient.Split split)
    {
        assertThat(split.batchRows).as(sql + ": batches").isNotEmpty();
        for (int b = 0; b < split.batchRows.size(); b++)
        {
            Map<String, String> metadata = split.batchMetadata.get(b);
            long complete = Long.parseLong(metadata.get(FlightSqlContract.COMPLETE_ROWS));
            assertThat(complete).as(sql + ": complete rows of batch " + b).isBetween(0L, (long) split.batchRows.get(b));
            if (b == split.batchRows.size() - 1)
                assertThat(complete).as(sql + ": the last batch is complete").isEqualTo((long) split.batchRows.get(b));
            String key = metadata.get(FlightSqlContract.LAST_PARTITION_KEY);
            if (key != null)
            {
                ByteBuffer bytes = ByteBuffer.wrap(java.util.Base64.getDecoder().decode(key));
                assertThat(metadata.get(FlightSqlContract.LAST_PARTITION_TOKEN)).as(sql + ": token of the last complete partition")
                                                                                 .isEqualTo(Long.toString(Murmur3Partitioner.instance.getToken(bytes).getLongValue()));
            }
        }
    }

    private static void assertUnsupported(ThrowingRunnable call)
    {
        assertThatThrownBy(call::run).isInstanceOf(FlightRuntimeException.class)
                                     .satisfies(e -> assertThat(FlightErrorReason.of((FlightRuntimeException) e)).as(e.getMessage())
                                                                                                                  .isEqualTo(FlightErrorReason.UNSUPPORTED));
    }

    private interface ThrowingRunnable
    {
        void run() throws Exception;
    }

    /** A retry after the last complete partition of any batch returns exactly the rows after that partition. */
    @Test
    public void startAfterRetryIsExact() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, s int static, PRIMARY KEY (k, c))");
        for (int k = 0; k < 60; k++)
        {
            for (int c = 0; c < k % 5; c++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, c, "v" + k + '.' + c);
            if (k % 5 == 0)
                execute("INSERT INTO %s (k, s) VALUES (?, ?)", k, k);
            if (k == 30)
                flush();
        }
        DatabaseDescriptor.setBulkReadBatchSize(30);
        String sql = "SELECT k, c, v, s FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        List<ByteBuffer> bounds = List.of(LongType.instance.decompose(Long.MIN_VALUE), LongType.instance.decompose(Long.MAX_VALUE));
        List<AbstractType<?>> boundTypes = List.of(LongType.instance, LongType.instance);
        BulkReadTesting.Reference expected = BulkReadTesting.reference(sql, bounds, FBUtilities.nowInSeconds());
        BulkReadClient.Split full = client.read(sql, expected.types, bounds, boundTypes);
        BulkReadTesting.assertRowsEqual(sql, expected.types, expected.rows, full.rows);
        assertThat(full.batchRows.size()).as("batches").isGreaterThan(10);

        int before = 0;
        int retries = 0;
        for (int b = 0; b < full.batchRows.size(); b++)
        {
            Map<String, String> metadata = full.batchMetadata.get(b);
            String key = metadata.get(FlightSqlContract.LAST_PARTITION_KEY);
            if (key != null)
            {
                int complete = before + Integer.parseInt(metadata.get(FlightSqlContract.COMPLETE_ROWS));
                BulkReadClient.Split rest = client.read(sql, expected.types, bounds, boundTypes,
                                                        superuser(FlightSqlContract.START_AFTER_PARTITION_KEY_HEADER, key));
                BulkReadTesting.assertRowsEqual("retry after batch " + b, expected.types,
                                                full.rows.subList(complete, full.rows.size()), rest.rows);
                retries++;
            }
            before += full.batchRows.get(b);
        }
        assertThat(retries).as("batches that named a complete partition").isGreaterThan(10);
    }

    /**
     * A client that stops taking batches does not keep the read order group: the split waits for it
     * between segments, so a read barrier passes, and the split then finishes with every row.
     */
    @Test
    public void slowClientDoesNotHoldTheReadOrder() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        // more than the HTTP/2 flow control windows hold, so the server must wait for the client
        String value = "x".repeat(8000);
        int partitions = 20000;
        for (int k = 0; k < partitions; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, value);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        DatabaseDescriptor.setBulkReadBatchSize(16 << 10);
        String sql = "SELECT k, v FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        FlightSqlClient.PreparedStatement prepared = flight.sql.prepare(sql, superuser());
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), flight.allocator))
        {
            params.allocateNew();
            ((BigIntVector) params.getVector(0)).setSafe(0, Long.MIN_VALUE);
            ((BigIntVector) params.getVector(1)).setSafe(0, Long.MAX_VALUE);
            params.setRowCount(1);
            prepared.setParameters(params);
            FlightInfo info = prepared.execute(superuser());
            long waitsBefore = BulkReadScan.clientWaits.get();
            try (FlightStream stream = flight.sql.getStream(info.getEndpoints().get(0).getTicket(), superuser()))
            {
                assertThat(stream.next()).isTrue();
                int rows = stream.getRoot().getRowCount();
                await().atMost(WAIT_SECONDS, TimeUnit.SECONDS).until(() -> BulkReadScan.clientWaits.get() > waitsBefore);

                OpOrder.Barrier barrier = cfs.readOrdering.newBarrier();
                barrier.issue();
                CountDownLatch passed = new CountDownLatch(1);
                Thread waiter = new Thread(() -> { barrier.await(); passed.countDown(); }, "read-barrier-waiter");
                waiter.start();
                assertThat(passed.await(WAIT_SECONDS, TimeUnit.SECONDS)).as("the read barrier passed while the client waits").isTrue();

                while (stream.next())
                    rows += stream.getRoot().getRowCount();
                assertThat(rows).isEqualTo(partitions);
            }
        }
        finally
        {
            prepared.close(superuser());
        }
    }

    /**
     * A bulk read never fails on tombstone_failure_threshold: a table of deleted rows, deleted cells and
     * expired TTL cells far past the threshold reads to its end with the rows CQL returns (read with the
     * threshold raised; at the threshold CQL fails), and the tombstones are counted.
     */
    @Test
    public void tombstonesPastTheFailureThresholdDoNotFailTheRead() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, w int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 864000");
        for (int k = 0; k < 20; k++)
        {
            for (int c = 0; c < 300; c++)
            {
                if (c % 10 == 0)
                    execute("INSERT INTO %s (k, c, v, w) VALUES (?, ?, ?, ?)", k, c, "live" + c, c);
                else if (c % 3 == 0)
                    execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?) USING TTL " + SHORT_TTL, k, c, "short" + c);
                else
                    execute("DELETE FROM %s WHERE k = ? AND c = ?", k, c);
            }
            execute("DELETE w FROM %s WHERE k = ? AND c = ?", k, 10);
            if (k == 10)
                flush();
        }
        long nowInSec = FBUtilities.nowInSeconds() + SHORT_TTL + 100;
        CassandraBackend.nowInSec = () -> nowInSec;
        String sql = "SELECT k, c, v, w FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        List<ByteBuffer> bounds = List.of(LongType.instance.decompose(Long.MIN_VALUE), LongType.instance.decompose(Long.MAX_VALUE));
        int warn = DatabaseDescriptor.getTombstoneWarnThreshold();
        int fail = DatabaseDescriptor.getTombstoneFailureThreshold();
        try
        {
            BulkReadTesting.Reference expected = BulkReadTesting.reference(sql, bounds, nowInSec);
            assertThat(expected.rows).hasSize(20 * 30);

            DatabaseDescriptor.setTombstoneWarnThreshold(10);
            DatabaseDescriptor.setTombstoneFailureThreshold(100);
            assertThatThrownBy(() -> BulkReadTesting.reference(sql, bounds, nowInSec))
            .isInstanceOf(org.apache.cassandra.db.filter.TombstoneOverwhelmingException.class);

            long tombstonesBefore = org.apache.cassandra.metrics.BulkReadMetrics.tombstonesScanned.getCount();
            DatabaseDescriptor.setBulkReadYieldBytes(64 << 20);
            DatabaseDescriptor.setBulkReadYieldIntervalMillis(60_000);
            BulkReadClient.Split actual = client.read(sql, expected.types, bounds, List.of(LongType.instance, LongType.instance));
            BulkReadTesting.assertRowsEqual(sql, expected.types, expected.rows, actual.rows);
            assertThat(org.apache.cassandra.metrics.BulkReadMetrics.tombstonesScanned.getCount() - tombstonesBefore)
            .as("tombstones counted").isGreaterThan(20 * 200);
        }
        finally
        {
            DatabaseDescriptor.setTombstoneWarnThreshold(warn);
            DatabaseDescriptor.setTombstoneFailureThreshold(fail);
        }
    }

    /**
     * A statement that restricts the whole partition key with = or IN, which CQL reads as single
     * partitions and the clients push down, reads those partitions of the split, and none outside it.
     * CQL returns the partitions of an IN in the order of the IN values; a split returns them in token
     * order (contract section 10), with LIMIT over that order, so the reference is sorted by token.
     */
    @Test
    public void wholePartitionKeyRestrictions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        for (int k = 0; k < 50; k++)
            for (int c = 0; c < 4; c++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, c, k * c);
        flush();
        execute("INSERT INTO %s (k, c, v) VALUES (7, 9, 1)");
        long token7 = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(7)).getLongValue();
        String from = " FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        List<AbstractType<?>> boundTypes = List.of(LongType.instance, LongType.instance, Int32Type.instance);
        long nowInSec = FBUtilities.nowInSeconds();
        CassandraBackend.nowInSec = () -> nowInSec;
        // each statement, and its limit (0 for none), applied to the reference after the sort
        Object[][] statements = { { "SELECT k, c, v" + from + " AND k = ?", 0 },
                                  { "SELECT k, c, v" + from + " AND k IN (3, ?, 11, 40)", 0 },
                                  { "SELECT k, c, v" + from + " AND k IN (3, ?, 11, 40)", 7 },
                                  { "SELECT k, v" + from + " AND k IN (3, ?, 11) AND c > 1", 0 },
                                  { "SELECT k, c" + from + " AND k = ? PER PARTITION LIMIT 2", 0 } };
        for (Object[] statement : statements)
        {
            String sql = (String) statement[0];
            int limit = (Integer) statement[1];
            for (long[] range : new long[][]{ { Long.MIN_VALUE, Long.MAX_VALUE }, { token7 - 1, token7 }, { token7, Long.MAX_VALUE } })
            {
                List<ByteBuffer> values = List.of(LongType.instance.decompose(range[0]), LongType.instance.decompose(range[1]), Int32Type.instance.decompose(7));
                BulkReadTesting.Reference expected = BulkReadTesting.reference(sql, values, nowInSec);
                List<List<ByteBuffer>> inTokenOrder = new ArrayList<>(expected.rows);
                // stable: the rows of a partition keep their clustering order
                inTokenOrder.sort(java.util.Comparator.comparingLong(row -> Murmur3Partitioner.instance.getToken(row.get(0)).getLongValue()));
                if (limit > 0 && inTokenOrder.size() > limit)
                    inTokenOrder = inTokenOrder.subList(0, limit);
                String bulkSql = limit > 0 ? sql + " LIMIT " + limit : sql;
                BulkReadClient.Split actual = client.read(bulkSql, expected.types, values, boundTypes);
                BulkReadTesting.assertRowsEqual(bulkSql + " over (" + range[0] + ", " + range[1] + ']', expected.types, inTokenOrder, actual.rows);
            }
        }
    }

    /** Statements this node does not serve yet are rejected when they are prepared. */
    @Test
    public void unsupportedStatementsAreRejectedAtPrepare() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, l list<int>, m map<text, int>, PRIMARY KEY (k, c))");
        String from = " FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        for (String sql : new String[]{ "SELECT count(*) AS n" + from,
                                        "SELECT k, sum(v) AS s" + from + " GROUP BY k",
                                        "SELECT v" + from + " AND l CONTAINS 1",
                                        "SELECT v" + from + " AND m CONTAINS KEY 'a'",
                                        "SELECT v" + from + " AND m['a'] = 1",
                                        "SELECT writetime(l)" + from,
                                        "SELECT v" + from + " ORDER BY c" })
            assertUnsupported(() -> flight.sql.prepare(sql, superuser()));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, n counter)");
        assertUnsupported(() -> flight.sql.prepare("SELECT n FROM " + KEYSPACE + '.' + currentTable()
                                                   + " WHERE token(k) > ? AND token(k) <= ? AND n > 1", superuser()));
    }

    /**
     * A column selected twice, a non-frozen collection or UDT among them, takes its cells once and gives
     * both outputs the same value; with a composite partition key, two clustering columns, static
     * collections, WRITETIME and TTL, across an sstable and the memtable.
     */
    @Test
    public void columnsSelectedTwiceMatchCql() throws Throwable
    {
        String udt = createType("CREATE TYPE IF NOT EXISTS %s (x int, y text)");
        createTable("CREATE TABLE %s (k1 int, k2 text, c1 text, c2 int, v text, n int, l list<int>, m map<text, int>, u " + udt + ", " +
                    "s text static, sm map<text, int> static, PRIMARY KEY ((k1, k2), c1, c2))");
        for (int k = 0; k < 30; k++)
        {
            for (int c = 0; c < 4; c++)
            {
                execute("INSERT INTO %s (k1, k2, c1, c2, v, n, l, m) VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TTL 100000",
                        k, "key-" + k, c % 2 == 0 ? "" : "c" + c, c, "v" + k + c, k * c, List.of(c, k), Map.of("a" + c, k, "b", c));
                if (c % 3 == 0)
                    execute("UPDATE %s SET u.x = ?, n = null WHERE k1 = ? AND k2 = ? AND c1 = ? AND c2 = ?", c, k, "key-" + k, c % 2 == 0 ? "" : "c" + c, c);
            }
            if (k % 2 == 0)
                execute("UPDATE %s SET s = ?, sm = ? WHERE k1 = ? AND k2 = ?", "s" + k, Map.of("x" + k, k), k, "key-" + k);
            if (k == 15)
                flush();
        }
        execute("INSERT INTO %s (k1, k2, s) VALUES (?, ?, ?)", 99, "static-only", "alone");
        String sql = "SELECT k1, k2, c1, c2, v, v AS v2, writetime(v) AS wv, ttl(v) AS tv, n, l, l AS l2, m, m AS m2, u, u AS u2, " +
                     "s, s AS s2, sm, sm AS sm2, token(k1, k2) AS t FROM " + KEYSPACE + '.' + currentTable() +
                     " WHERE token(k1, k2) > ? AND token(k1, k2) <= ?";
        List<ByteBuffer> bounds = List.of(LongType.instance.decompose(Long.MIN_VALUE), LongType.instance.decompose(Long.MAX_VALUE));
        long nowInSec = FBUtilities.nowInSeconds();
        CassandraBackend.nowInSec = () -> nowInSec;
        BulkReadTesting.Reference expected = BulkReadTesting.reference(sql, bounds, nowInSec);
        BulkReadClient.Split actual = client.read(sql, expected.types, bounds, List.of(LongType.instance, LongType.instance));
        BulkReadTesting.assertRowsEqual(sql, expected.types, expected.rows, actual.rows);
        assertThat(actual.rows).hasSize(121);
    }

    /** Counters read as their totals, as CQL returns them. */
    @Test
    public void countersMatchCql() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n counter, PRIMARY KEY (k, c))");
        for (int k = 0; k < 20; k++)
            for (int c = 0; c < 3; c++)
            {
                execute("UPDATE %s SET n = n + ? WHERE k = ? AND c = ?", (long) k * c, k, c);
                if (k % 2 == 0)
                    execute("UPDATE %s SET n = n - 1 WHERE k = ? AND c = ?", k, c);
            }
        flush();
        execute("UPDATE %s SET n = n + 5 WHERE k = 1 AND c = 1");
        String sql = "SELECT k, c, n FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        List<ByteBuffer> bounds = List.of(LongType.instance.decompose(Long.MIN_VALUE), LongType.instance.decompose(Long.MAX_VALUE));
        BulkReadTesting.Reference expected = BulkReadTesting.reference(sql, bounds, FBUtilities.nowInSeconds());
        BulkReadClient.Split actual = client.read(sql, expected.types, bounds, List.of(LongType.instance, LongType.instance));
        BulkReadTesting.assertRowsEqual(sql, expected.types, expected.rows, actual.rows);
        assertThat(actual.rows).hasSize(60);
    }
}
