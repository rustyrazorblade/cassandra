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

package org.apache.cassandra.test.microbench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

import io.netty.buffer.ByteBuf;

/**
 * Measures the per-connection cost a driver pays when it reads the schema.  On connect, a driver issues
 * {@code SELECT * FROM system_schema.keyspaces / .tables / .columns}.  The server reads the schema tables,
 * materialises a {@link org.apache.cassandra.cql3.ResultSet}, and encodes it into a native-protocol
 * {@code RESULT} message body.  This benchmark reproduces that hot path at increasing table counts.
 *
 * Scenario:
 *  - One user keyspace "bench_ks" (SimpleStrategy, RF 1) with {@code tableCount} tables.
 *  - Each table has 8 regular columns of mixed types plus a compound primary key, so ~10 columns total.
 *  - The system_schema queries also return the built-in system keyspaces (system, system_schema, ...),
 *    so the encoded row count is slightly larger than tableCount; the benchmark logs the real row count.
 *  - ProtocolVersion.CURRENT (V5 in cassandra-6.0).
 *
 * Benchmarked ops:
 *  - readAndEncode{Tables,Columns,Keyspaces}: the faithful connection hot path (schema read + ResultSet
 *    materialisation + encodedSize + encode into a pooled ByteBuf, then release).
 *  - encodeOnly{Tables,Columns}: encode a ResultMessage.Rows captured once in setup.  Comparing this against
 *    readAndEncode isolates the pure serialization cost from the read/materialisation cost.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = "-Xmx1G")
@Threads(1)
@State(Scope.Benchmark)
public class SchemaResultSetBench extends CQLTester
{
    static final ProtocolVersion VERSION = ProtocolVersion.CURRENT;
    static final String KEYSPACE = "bench_ks";

    static final String TABLES_QUERY = "SELECT * FROM system_schema.tables";
    static final String COLUMNS_QUERY = "SELECT * FROM system_schema.columns";
    static final String KEYSPACES_QUERY = "SELECT * FROM system_schema.keyspaces";

    // Directory where the encoded ResultSet sizes are written, one file per tableCount.
    static final String SIZE_OUT_DIR = "/Users/jonathan.haddad/dev/cassandra/clusters/metrics21667/profiles/schema-serialization/sizes";

    @Param({ "100", "250", "500", "1000" })
    int tableCount;

    // Prepared select statements, reused across invocations (a driver re-issues the same query text).
    SelectStatement tablesSelect;
    SelectStatement columnsSelect;
    SelectStatement keyspacesSelect;

    // ResultMessage.Rows captured once, so encodeOnly benchmarks measure pure serialization.
    ResultMessage.Rows tablesRows;
    ResultMessage.Rows columnsRows;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CQLTester.setUpClass();
        schemaChange("CREATE KEYSPACE " + KEYSPACE +
                     " WITH replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } AND durable_writes = false");

        for (int i = 0; i < tableCount; i++)
        {
            String cql = String.format("CREATE TABLE %s.tbl_%05d (" +
                                       "pk bigint, ck bigint, " +
                                       "c0 text, c1 int, c2 double, c3 boolean, " +
                                       "c4 timestamp, c5 uuid, c6 blob, c7 bigint, " +
                                       "PRIMARY KEY (pk, ck))", KEYSPACE, i);
            schemaChange(cql);
        }

        tablesSelect = prepareSelect(TABLES_QUERY);
        columnsSelect = prepareSelect(COLUMNS_QUERY);
        keyspacesSelect = prepareSelect(KEYSPACES_QUERY);

        // Capture rows once for the encode-only benchmarks.
        tablesRows = read(tablesSelect);
        columnsRows = read(columnsSelect);
        ResultMessage.Rows keyspacesRows = read(keyspacesSelect);

        // Report serialized sizes (bytes on the wire for the RESULT body) — a required deliverable.
        // JMH suppresses forked-VM stderr, so write the sizes to a durable file, one per tableCount.
        writeSizes(tablesRows, columnsRows, keyspacesRows);
    }

    private void writeSizes(ResultMessage.Rows tables, ResultMessage.Rows columns, ResultMessage.Rows keyspaces) throws IOException
    {
        StringBuilder sb = new StringBuilder();
        sb.append("SchemaResultSetBench encoded ResultSet sizes\n");
        sb.append("tableCount=").append(tableCount).append(" (user tables in ").append(KEYSPACE).append("; queries also return system keyspaces)\n");
        sb.append("protocol=").append(VERSION).append("\n");
        appendSize(sb, "keyspaces", keyspaces);
        appendSize(sb, "tables", tables);
        appendSize(sb, "columns", columns);
        int total = ResultMessage.Rows.subcodec.encodedSize(keyspaces, VERSION)
                    + ResultMessage.Rows.subcodec.encodedSize(tables, VERSION)
                    + ResultMessage.Rows.subcodec.encodedSize(columns, VERSION);
        sb.append(String.format("  %-10s bytes=%d%n", "TOTAL", total));

        Path dir = Paths.get(SIZE_OUT_DIR);
        Files.createDirectories(dir);
        Files.write(dir.resolve(String.format("sizes-%04d.txt", tableCount)), sb.toString().getBytes());
    }

    private static void appendSize(StringBuilder sb, String name, ResultMessage.Rows rows)
    {
        int rowCount = rows.result.rows.size();
        int bytes = ResultMessage.Rows.subcodec.encodedSize(rows, VERSION);
        sb.append(String.format("  %-10s rows=%d encodedBytes=%d%n", name, rowCount, bytes));
    }

    @TearDown(Level.Trial)
    public void teardown() throws Exception
    {
        CQLTester.cleanup();
    }

    private static SelectStatement prepareSelect(String query)
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(query);
        return (SelectStatement) prepared.statement;
    }

    /** Faithful reproduction of the internal select path used by QueryProcessor.executeInternalWithNow. */
    private static ResultMessage.Rows read(SelectStatement select)
    {
        long nowInSec = FBUtilities.nowInSeconds();
        return select.executeInternal(QueryProcessor.internalQueryState(),
                                      QueryProcessor.makeInternalOptionsWithNowInSec(select, nowInSec, new Object[0]),
                                      nowInSec,
                                      Dispatcher.RequestTime.forImmediateExecution());
    }

    /** Mirror of Message.encode: encodedSize -> allocate -> encode -> (caller releases). Returns byte count. */
    private static int encode(ResultMessage.Rows rows)
    {
        int size = ResultMessage.Rows.subcodec.encodedSize(rows, VERSION);
        ByteBuf buf = CBUtil.allocator.buffer(size);
        try
        {
            ResultMessage.Rows.subcodec.encode(rows, buf, VERSION);
            return buf.readableBytes();
        }
        finally
        {
            buf.release();
        }
    }

    @Benchmark
    public int readAndEncodeTables()
    {
        return encode(read(tablesSelect));
    }

    @Benchmark
    public int readAndEncodeColumns()
    {
        return encode(read(columnsSelect));
    }

    @Benchmark
    public int readAndEncodeKeyspaces()
    {
        return encode(read(keyspacesSelect));
    }

    @Benchmark
    public int encodeOnlyTables()
    {
        return encode(tablesRows);
    }

    @Benchmark
    public int encodeOnlyColumns()
    {
        return encode(columnsRows);
    }
}
