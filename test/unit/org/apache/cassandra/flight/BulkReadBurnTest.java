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

import org.apache.arrow.flight.CallOption;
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
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads a whole table as splits that cover the ring, through DoGet, and checks the rows, in order,
 * against one CQL read of the whole ring on the iterator path: no gap, no overlap, every value
 * the same.  Half the data is in sstables, half in the memtable, with deletions.
 *
 * <p>Properties: {@code cassandra.test.bulk_read_burn_rows} (default {@value #DEFAULT_ROWS}),
 * {@code cassandra.test.bulk_read_burn_splits} (default {@value #DEFAULT_SPLITS}).
 */
@RunWith(Parameterized.class)
public class BulkReadBurnTest extends CQLTester
{
    private static final Logger logger = LoggerFactory.getLogger(BulkReadBurnTest.class);

    private static final int DEFAULT_ROWS = 100_000;
    private static final int DEFAULT_SPLITS = 16;
    private static final int ROWS = Integer.getInteger("cassandra.test.bulk_read_burn_rows", DEFAULT_ROWS); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    private static final int SPLITS = Integer.getInteger("cassandra.test.bulk_read_burn_splits", DEFAULT_SPLITS); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    private static final int ROWS_PER_PARTITION = 10;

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
        flight.close();
        service.stop();
    }

    private static CallOption superuser()
    {
        return FlightTestClient.headers("cassandra", "cassandra");
    }

    @Before
    public void pinFormat()
    {
        useSuperUser();
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(format);
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
        CassandraBackend.nowInSec = FBUtilities::nowInSeconds;
    }

    @Test
    public void splitsCoverTheRingExactly() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, n bigint, s int static, PRIMARY KEY (k, c))");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        int partitions = Math.max(1, ROWS / ROWS_PER_PARTITION);
        for (int k = 0; k < partitions; k++)
        {
            for (int c = 0; c < ROWS_PER_PARTITION; c++)
                execute("INSERT INTO %s (k, c, v, n) VALUES (?, ?, ?, ?)", k, c, "value-" + k + '-' + c, (long) k * c);
            if (k % 10 == 0)
                execute("UPDATE %s SET s = ? WHERE k = ?", k, k);
            if (k % 17 == 0)
                execute("DELETE FROM %s WHERE k = ? AND c = ?", k, 3);
            if (k % 101 == 0)
                execute("DELETE FROM %s WHERE k = ? AND c > ?", k, 6);
            if (k == partitions / 2)
                flush();
        }

        long nowInSec = FBUtilities.nowInSeconds();
        CassandraBackend.nowInSec = () -> nowInSec;
        String sql = "SELECT k, c, v, n, s, token(k) FROM " + KEYSPACE + '.' + currentTable() + " WHERE token(k) > ? AND token(k) <= ?";
        List<AbstractType<?>> boundTypes = List.of(LongType.instance, LongType.instance);
        BulkReadTesting.Reference expected = BulkReadTesting.reference(sql, bounds(Long.MIN_VALUE, Long.MAX_VALUE), nowInSec);
        assertThat(expected.rows.size()).as("rows in the table").isGreaterThan(ROWS * 8 / 10);

        List<List<ByteBuffer>> actual = new ArrayList<>(expected.rows.size());
        long started = System.nanoTime();
        long[] edges = edges(SPLITS);
        int batches = 0;
        for (int i = 0; i < SPLITS; i++)
        {
            BulkReadClient.Split split = client.read(sql, expected.types, bounds(edges[i], edges[i + 1]), boundTypes);
            actual.addAll(split.rows);
            batches += split.batchRows.size();
        }
        long nanos = System.nanoTime() - started;
        logger.info("{} format={}: {} rows in {} splits, {} batches, {} ms, {} rows/s", getClass().getSimpleName(), format,
                    actual.size(), SPLITS, batches, nanos / 1_000_000, actual.size() * 1_000_000_000L / Math.max(1, nanos));
        BulkReadTesting.assertRowsEqual("the splits of the ring", expected.types, expected.rows, actual);
    }

    private static List<ByteBuffer> bounds(long start, long end)
    {
        return List.of(LongType.instance.decompose(start), LongType.instance.decompose(end));
    }

    /** {@code n + 1} token edges from the minimum to the maximum token, evenly spaced. */
    private static long[] edges(int n)
    {
        long[] edges = new long[n + 1];
        BigInteger min = BigInteger.valueOf(Long.MIN_VALUE);
        BigInteger width = BigInteger.valueOf(Long.MAX_VALUE).subtract(min);
        for (int i = 0; i <= n; i++)
            edges[i] = min.add(width.multiply(BigInteger.valueOf(i)).divide(BigInteger.valueOf(n))).longValue();
        return edges;
    }
}
