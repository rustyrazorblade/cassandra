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
package org.apache.cassandra.flight.mock;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.flight.impl.FlightServiceGrpc;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.flight.sql.util.TableRef;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.DenseUnionVector;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.flight.ArrowValueReader;
import org.apache.cassandra.flight.FlightErrorReason;
import org.apache.cassandra.flight.FlightSqlContract;
import org.apache.cassandra.flight.fixtures.FixtureCase;
import org.apache.cassandra.flight.fixtures.Fixtures;
import org.apache.cassandra.utils.JsonUtils;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A round trip from an arrow-java Flight SQL client through the mock server, as a client of the contract would run it. */
public class MockFlightSqlServerTest
{
    private static MockFlightSqlServer server;
    private static Location location;
    private BufferAllocator allocator;
    private FlightClient client;
    private FlightSqlClient sql;

    @BeforeClass
    public static void start() throws Exception
    {
        DatabaseDescriptor.clientInitialization();
        server = new MockFlightSqlServer(Location.forGrpcInsecure("127.0.0.1", 0), "cassandra", "cassandra", 4, 1,
                                         List.of("127.0.0.1:9044", "127.0.0.2:9044"), null, null);
        location = Location.forGrpcInsecure("127.0.0.1", server.port());
    }

    @AfterClass
    public static void stop() throws Exception
    {
        server.close();
    }

    @Before
    public void connect()
    {
        allocator = new RootAllocator();
        client = FlightClient.builder(allocator, location).build();
        sql = new FlightSqlClient(client);
    }

    @After
    public void disconnect() throws Exception
    {
        sql.close();
        allocator.close();
    }

    private static CallOption headers(String... extra)
    {
        FlightCallHeaders headers = new FlightCallHeaders();
        headers.insert("authorization", "Basic " + Base64.getEncoder().encodeToString("cassandra:cassandra".getBytes(StandardCharsets.UTF_8)));
        headers.insert(FlightSqlContract.CONTRACT_VERSION_HEADER, FlightSqlContract.CONTRACT_VERSION);
        for (int i = 0; i < extra.length; i += 2)
            headers.insert(extra[i], extra[i + 1]);
        return new HeaderCallOption(headers);
    }

    /** All batches of the info's single endpoint, as rows of serialized values. */
    private List<List<ByteBuffer>> fetch(FlightInfo info, List<AbstractType<?>> types, List<Map<String, String>> batches, CallOption option) throws Exception
    {
        assertThat(info.getEndpoints()).hasSize(1);
        List<List<ByteBuffer>> rows = new ArrayList<>();
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), option))
        {
            while (stream.next())
            {
                VectorSchemaRoot root = stream.getRoot();
                for (int r = 0; r < root.getRowCount(); r++)
                {
                    List<ByteBuffer> row = new ArrayList<>();
                    for (int c = 0; c < types.size(); c++)
                        row.add(ArrowValueReader.read(root.getVector(c), r, types.get(c)));
                    rows.add(row);
                }
                ArrowBuf metadata = stream.getLatestMetadata();
                if (batches != null)
                {
                    assertThat(metadata).as("every batch of a scan carries metadata").isNotNull();
                    byte[] bytes = new byte[(int) metadata.readableBytes()];
                    metadata.getBytes(0, bytes);
                    @SuppressWarnings("unchecked")
                    Map<String, String> map = new HashMap<>((Map<String, String>) JsonUtils.decodeJson(new String(bytes, StandardCharsets.UTF_8)));
                    map.put("rows", Integer.toString(root.getRowCount()));
                    batches.add(map);
                }
            }
        }
        return rows;
    }

    /**
     * Each batch names the last complete partition: complete_rows counts its leading rows of partitions that
     * ended, and the token and key are those of the last of them, left out when no partition ended.
     */
    private static void assertBatchMetadata(Fixtures.Built built, int first, int end, List<Map<String, String>> batches)
    {
        int row = first;
        for (Map<String, String> batch : batches)
        {
            int count = Integer.parseInt(batch.get("rows"));
            int complete = 0;
            for (int i = row; i < row + count; i++)
                if (i + 1 == end || !built.partitionKeys.get(i + 1).equals(built.partitionKeys.get(i)))
                    complete = i - row + 1;
            assertThat(batch.get(FlightSqlContract.COMPLETE_ROWS)).as(built.source.name + " batch at row " + row).isEqualTo(Integer.toString(complete));
            if (complete == 0)
            {
                assertThat(batch).doesNotContainKeys(FlightSqlContract.LAST_PARTITION_TOKEN, FlightSqlContract.LAST_PARTITION_KEY);
            }
            else
            {
                int last = row + complete - 1;
                assertThat(batch.get(FlightSqlContract.LAST_PARTITION_TOKEN)).isEqualTo(Long.toString(built.tokens.get(last)));
                assertThat(batch.get(FlightSqlContract.LAST_PARTITION_KEY))
                .isEqualTo(Base64.getEncoder().encodeToString(org.apache.cassandra.utils.ByteBufferUtil.getArray(built.partitionKeys.get(last))));
            }
            row += count;
        }
        assertThat(row).isEqualTo(end);
    }

    private static class Split
    {
        final long start;
        final long end;
        final long epoch;

        Split(long start, long end, long epoch)
        {
            this.start = start;
            this.end = end;
            this.epoch = epoch;
        }
    }

    private List<Split> plan(String keyspace, String table) throws Exception
    {
        try (Prepared prepared = prepare("SELECT \"range_start\", \"range_end\", \"replicas\", \"epoch\" "
                                                                       + "FROM \"system_views\".\"bulk_read_splits\" WHERE \"keyspace_name\" = ? AND \"table_name\" = ?",
                                                                       headers()))
        {
            try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), allocator))
            {
                params.allocateNew();
                ((VarCharVector) params.getVector(0)).setSafe(0, keyspace.getBytes(StandardCharsets.UTF_8));
                ((VarCharVector) params.getVector(1)).setSafe(0, table.getBytes(StandardCharsets.UTF_8));
                params.setRowCount(1);
                prepared.setParameters(params);
                FlightInfo info = prepared.execute(headers());
                List<Split> splits = new ArrayList<>();
                try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), headers()))
                {
                    while (stream.next())
                    {
                        VectorSchemaRoot root = stream.getRoot();
                        for (int r = 0; r < root.getRowCount(); r++)
                        {
                            assertThat(root.getVector("replicas").getObject(r).toString()).contains("127.0.0.1:9044", "127.0.0.2:9044");
                            splits.add(new Split(((BigIntVector) root.getVector("range_start")).get(r),
                                                 ((BigIntVector) root.getVector("range_end")).get(r),
                                                 ((BigIntVector) root.getVector("epoch")).get(r)));
                        }
                    }
                }
                return splits;
            }
        }
    }

    /** A prepared statement that is closed with credentials, like every other call. */
    private final class Prepared implements AutoCloseable
    {
        final FlightSqlClient.PreparedStatement statement;

        Prepared(FlightSqlClient.PreparedStatement statement)
        {
            this.statement = statement;
        }

        Schema getParameterSchema()
        {
            return statement.getParameterSchema();
        }

        Schema getResultSetSchema()
        {
            return statement.getResultSetSchema();
        }

        void setParameters(VectorSchemaRoot root)
        {
            statement.setParameters(root);
        }

        FlightInfo execute(CallOption option)
        {
            return statement.execute(option);
        }

        @Override
        public void close()
        {
            statement.close(headers());
        }
    }

    private Prepared prepare(String query, CallOption... options)
    {
        return new Prepared(sql.prepare(query, options));
    }

    private FlightInfo execute(Prepared prepared, Split split, CallOption option)
    {
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), allocator))
        {
            params.allocateNew();
            ((BigIntVector) params.getVector(0)).setSafe(0, split.start);
            ((BigIntVector) params.getVector(1)).setSafe(0, split.end);
            params.setRowCount(1);
            prepared.setParameters(params);
            return prepared.execute(option);
        }
    }

    @Test
    public void everyScanFixtureRoundTripsThroughTheSplits() throws Exception
    {
        int fixturesRead = 0;
        for (Fixtures.Built built : Fixtures.buildAll())
        {
            if (built.isAggregate())
                continue;
            List<Split> splits = plan(FixtureCase.KEYSPACE, built.source.name);
            assertThat(splits).hasSize(4);
            assertThat(splits.get(0).start).isEqualTo(Long.MIN_VALUE);
            assertThat(splits.get(3).end).isEqualTo(Long.MAX_VALUE);
            for (int i = 1; i < splits.size(); i++)
                assertThat(splits.get(i).start).isEqualTo(splits.get(i - 1).end);

            String statement = built.cql.substring(built.cql.lastIndexOf("SELECT "), built.cql.lastIndexOf(';'));
            List<List<ByteBuffer>> rows = new ArrayList<>();
            try (Prepared prepared = prepare(statement, headers()))
            {
                assertThat(prepared.getResultSetSchema()).isEqualTo(built.schema);
                for (Split split : splits)
                {
                    CallOption option = headers(FlightSqlContract.PLAN_EPOCH_HEADER, Long.toString(split.epoch));
                    FlightInfo info = execute(prepared, split, option);
                    assertThat(info.getSchema()).isEqualTo(built.schema);
                    List<Map<String, String>> batches = new ArrayList<>();
                    int first = rows.size();
                    rows.addAll(fetch(info, built.writerTypes, batches, option));
                    assertBatchMetadata(built, first, rows.size(), batches);
                }
            }
            assertThat(rows).as(built.source.name).hasSize(built.rows.size());
            for (int r = 0; r < rows.size(); r++)
                for (int c = 0; c < built.writerTypes.size(); c++)
                {
                    ByteBuffer expected = built.rows.get(r).get(c);
                    ByteBuffer actual = rows.get(r).get(c);
                    if (expected == null || (!expected.hasRemaining() && actual == null))
                        assertThat(actual).as(built.source.name + " " + r + "," + c).isNull();
                    else
                        assertThat(actual).as(built.source.name + " " + r + "," + c).isEqualTo(expected);
                }
            fixturesRead++;
        }
        assertThat(fixturesRead).isGreaterThanOrEqualTo(15);
    }

    @Test
    public void partialAggregatesGiveOneRowPerSplitWithoutGroupBy() throws Exception
    {
        Fixtures.Built built = Fixtures.build(FixtureCases().stream().filter(c -> c.name.equals("partial_global")).findFirst().get());
        String statement = built.cql.substring(built.cql.lastIndexOf("SELECT "), built.cql.lastIndexOf(';'));
        long count = 0;
        try (Prepared prepared = prepare(statement, headers()))
        {
            for (Split split : plan(FixtureCase.KEYSPACE, built.source.name))
            {
                List<List<ByteBuffer>> rows = fetch(execute(prepared, split, headers()), built.writerTypes, null, headers());
                assertThat(rows).hasSize(1);
                count += org.apache.cassandra.db.marshal.LongType.instance.compose(rows.get(0).get(0));
            }
        }
        assertThat(count).isEqualTo(2);
    }

    private static List<FixtureCase> FixtureCases()
    {
        return org.apache.cassandra.flight.fixtures.FixtureCases.all();
    }

    @Test
    public void sqlInfoCarriesTheCassandraEntries() throws Exception
    {
        FlightInfo info = sql.getSqlInfo(new int[0], headers());
        Map<Integer, String> entries = new HashMap<>();
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), headers()))
        {
            while (stream.next())
            {
                VectorSchemaRoot root = stream.getRoot();
                UInt4Vector names = (UInt4Vector) root.getVector("info_name");
                DenseUnionVector values = (DenseUnionVector) root.getVector("value");
                for (int r = 0; r < root.getRowCount(); r++)
                    entries.put((int) names.getValueAsLong(r), String.valueOf(values.getObject(r)));
            }
        }
        assertThat(entries.get(FlightSqlContract.SQL_INFO_SUPPORTED_CONTRACT_VERSIONS)).isEqualTo("[\"1\"]");
        assertThat(entries.get(FlightSqlContract.SQL_INFO_FEATURES)).contains("prepared_statements", "partial_aggregates");
        assertThat(entries.get(FlightSqlContract.SQL_INFO_PUSHED_FILTER_OPERATORS)).contains("CONTAINS KEY");
        assertThat(entries.get(FlightSqlContract.SQL_INFO_PARTITIONER)).isEqualTo("org.apache.cassandra.dht.Murmur3Partitioner");
        assertThat(entries.get(FlightSqlContract.SQL_INFO_BULK_READ_SLOTS)).isEqualTo("4");
        assertThat(entries.get(FlightSql.SqlInfo.SQL_IDENTIFIER_QUOTE_CHAR_VALUE)).isEqualTo("\"");
        assertThat(entries.get(FlightSql.SqlInfo.SQL_SEARCH_STRING_ESCAPE_VALUE)).isEqualTo("\\");
        assertThat(entries.get(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_READ_ONLY_VALUE)).isEqualTo("true");
    }

    @Test
    public void catalogCalls() throws Exception
    {
        assertThat(count(sql.getCatalogs(headers()))).isZero();
        assertThat(column(sql.getSchemas(null, null, headers()), "db_schema_name")).containsExactly("fixtures", "system_views");
        assertThat(column(sql.getTables(null, "fixtures", "partial\\_%", null, false, headers()), "table_name"))
        .containsExactly("partial_global", "partial_global_no_rows", "partial_group_by");
        FlightInfo withSchema = sql.getTables(null, "fixtures", "key\\_metadata", null, true, headers());
        try (FlightStream stream = sql.getStream(withSchema.getEndpoints().get(0).getTicket(), headers()))
        {
            assertThat(stream.next()).isTrue();
            org.apache.arrow.vector.VarBinaryVector schemas = (org.apache.arrow.vector.VarBinaryVector) stream.getRoot().getVector("table_schema");
            Schema schema = org.apache.arrow.vector.ipc.message.MessageSerializer.deserializeSchema(
            new org.apache.arrow.vector.ipc.ReadChannel(java.nio.channels.Channels.newChannel(new java.io.ByteArrayInputStream(schemas.get(0)))));
            assertThat(schema.getFields()).extracting(org.apache.arrow.vector.types.pojo.Field::getName).containsExactly("a", "b", "c1", "c2", "v");
        }
        assertThat(column(sql.getPrimaryKeys(TableRef.of(null, "fixtures", "key_metadata"), headers()), "column_name"))
        .containsExactly("a", "b", "c1", "c2");
        assertThat(count(sql.getExportedKeys(TableRef.of(null, "fixtures", "key_metadata"), headers()))).isZero();
        assertThat(count(sql.getXdbcTypeInfo(headers()))).isZero();
        try (Prepared prepared = prepare("SELECT * FROM fixtures.static_columns WHERE token(k) > ? AND token(k) <= ?", headers()))
        {
            assertThat(prepared.getParameterSchema().getFields()).extracting(org.apache.arrow.vector.types.pojo.Field::getName)
                                                                  .containsExactly("range_start", "range_end");
        }
    }

    private int count(FlightInfo info) throws Exception
    {
        int rows = 0;
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), headers()))
        {
            while (stream.next())
                rows += stream.getRoot().getRowCount();
        }
        return rows;
    }

    private List<String> column(FlightInfo info, String name) throws Exception
    {
        List<String> values = new ArrayList<>();
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), headers()))
        {
            while (stream.next())
            {
                VarCharVector v = (VarCharVector) stream.getRoot().getVector(name);
                for (int r = 0; r < stream.getRoot().getRowCount(); r++)
                    values.add(v.getObject(r).toString());
            }
        }
        return values;
    }

    private static final String SPLIT_QUERY = "SELECT \"k\", \"i32\" FROM \"fixtures\".\"integer_types\" WHERE token(\"k\") > ? AND token(\"k\") <= ?";

    private static void assertReason(Runnable call, FlightErrorReason reason)
    {
        assertThatThrownBy(call::run).isInstanceOf(FlightRuntimeException.class)
                                     .satisfies(e -> {
                                         FlightRuntimeException f = (FlightRuntimeException) e;
                                         assertThat(FlightErrorReason.of(f)).as(f.toString()).isEqualTo(reason);
                                         FlightStatusCode expected = reason == FlightErrorReason.STALE_REPLICAS ? FlightStatusCode.INVALID_ARGUMENT : reason.flightCode;
                                         assertThat(f.status().code()).isEqualTo(expected);
                                     });
    }

    @Test
    public void everyContractErrorCanBeInjected() throws Exception
    {
        Split whole = new Split(Long.MIN_VALUE, Long.MAX_VALUE, server.backend.epoch());
        for (FlightErrorReason reason : FlightErrorReason.values())
        {
            CallOption inject = headers(MockFlightSqlServer.INJECT_HEADER, reason.reason);
            switch (reason)
            {
                case UNSUPPORTED:
                    assertReason(() -> prepare(SPLIT_QUERY, inject), reason);
                    break;
                case STALE_REPLICAS:
                case UNAUTHORIZED:
                case UNAUTHENTICATED:
                    try (Prepared prepared = prepare(SPLIT_QUERY, headers()))
                    {
                        assertReason(() -> execute(prepared, whole, inject), reason);
                    }
                    break;
                default:
                    try (Prepared prepared = prepare(SPLIT_QUERY, headers()))
                    {
                        FlightInfo info = execute(prepared, whole, headers());
                        assertReason(() -> {
                            try
                            {
                                fetch(info, List.of(org.apache.cassandra.db.marshal.Int32Type.instance), null, inject);
                            }
                            catch (FlightRuntimeException e)
                            {
                                throw e;
                            }
                            catch (Exception e)
                            {
                                throw new RuntimeException(e);
                            }
                        }, reason);
                    }
            }
        }
    }

    @Test
    public void staleReplicasIsFailedPreconditionOnTheWire() throws Exception
    {
        ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port()).usePlaintext().build();
        try
        {
            Metadata metadata = new Metadata();
            metadata.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER),
                         "Basic " + Base64.getEncoder().encodeToString("cassandra:cassandra".getBytes(StandardCharsets.UTF_8)));
            metadata.put(Metadata.Key.of(MockFlightSqlServer.INJECT_HEADER, Metadata.ASCII_STRING_MARSHALLER), "stale_replicas");
            FlightServiceGrpc.FlightServiceBlockingStub stub = FlightServiceGrpc.newBlockingStub(channel)
                                                                                .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
            FlightSql.CommandPreparedStatementQuery command = FlightSql.CommandPreparedStatementQuery.newBuilder()
                                                                                                   .setPreparedStatementHandle(ByteString.copyFrom(new byte[]{ 1 }))
                                                                                                   .build();
            Flight.FlightDescriptor descriptor = Flight.FlightDescriptor.newBuilder()
                                                                        .setType(Flight.FlightDescriptor.DescriptorType.CMD)
                                                                        .setCmd(ByteString.copyFrom(Any.pack(command).toByteArray()))
                                                                        .build();
            assertThatThrownBy(() -> stub.getFlightInfo(descriptor))
            .isInstanceOf(StatusRuntimeException.class)
            .satisfies(e -> {
                StatusRuntimeException s = (StatusRuntimeException) e;
                assertThat(s.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                assertThat(s.getTrailers().get(Metadata.Key.of(FlightSqlContract.ERROR_REASON_TRAILER, Metadata.ASCII_STRING_MARSHALLER)))
                .isEqualTo("stale_replicas");
            });
        }
        finally
        {
            channel.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void loginAndContractVersionAreChecked()
    {
        FlightCallHeaders bad = new FlightCallHeaders();
        bad.insert("authorization", "Basic " + Base64.getEncoder().encodeToString("cassandra:wrong".getBytes(StandardCharsets.UTF_8)));
        assertReason(() -> prepare(SPLIT_QUERY, new HeaderCallOption(bad)), FlightErrorReason.UNAUTHENTICATED);
        assertReason(() -> prepare(SPLIT_QUERY), FlightErrorReason.UNAUTHENTICATED);
        assertReason(() -> prepare(SPLIT_QUERY, headers(FlightSqlContract.CONTRACT_VERSION_HEADER, "99")), FlightErrorReason.UNSUPPORTED);
        assertReason(() -> prepare(SPLIT_QUERY.replace("WHERE", "WHERE \"v\" = 1 OR"), headers()), FlightErrorReason.UNSUPPORTED);
        assertReason(() -> prepare(SPLIT_QUERY + " ORDER BY \"k\"", headers()), FlightErrorReason.UNSUPPORTED);
    }

    @Test
    public void bearerTokenFromTheHandshake() throws Exception
    {
        java.util.Optional<org.apache.arrow.flight.grpc.CredentialCallOption> token = client.authenticateBasicToken("cassandra", "cassandra");
        assertThat(token).isPresent();
        assertThat(count(sql.getCatalogs(token.get()))).isZero();
    }

    @Test
    public void staleReplicasAfterTheEpochMoves() throws Exception
    {
        List<Split> splits = plan(FixtureCase.KEYSPACE, "integer_types");
        server.backend.advanceEpoch();
        try (Prepared prepared = prepare(SPLIT_QUERY, headers()))
        {
            Split old = splits.get(0);
            assertReason(() -> execute(prepared, old, headers(FlightSqlContract.PLAN_EPOCH_HEADER, Long.toString(old.epoch))), FlightErrorReason.STALE_REPLICAS);
            List<Split> again = plan(FixtureCase.KEYSPACE, "integer_types");
            assertThat(again.get(0).epoch).isEqualTo(old.epoch + 1);
            execute(prepared, again.get(0), headers(FlightSqlContract.PLAN_EPOCH_HEADER, Long.toString(again.get(0).epoch)));
        }
    }

    @Test
    public void slowStreamAndFailureInTheMiddle() throws Exception
    {
        Split whole = new Split(Long.MIN_VALUE, Long.MAX_VALUE, server.backend.epoch());
        try (Prepared prepared = prepare(SPLIT_QUERY, headers()))
        {
            FlightInfo info = execute(prepared, whole, headers());
            long started = System.nanoTime();
            List<List<ByteBuffer>> rows = fetch(info, List.of(org.apache.cassandra.db.marshal.Int32Type.instance),
                                                null, headers(MockFlightSqlServer.INJECT_HEADER, MockFlightSqlServer.SLOW_STREAM,
                                                              MockFlightSqlServer.DELAY_HEADER, "200"));
            assertThat(rows).hasSize(4);
            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isGreaterThanOrEqualTo(600);

            List<List<ByteBuffer>> received = new ArrayList<>();
            assertThatThrownBy(() -> {
                try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(),
                                                         headers(MockFlightSqlServer.INJECT_HEADER, MockFlightSqlServer.FAIL_MID_STREAM)))
                {
                    while (stream.next())
                        received.add(List.of());
                }
            }).isInstanceOf(FlightRuntimeException.class)
              .satisfies(e -> assertThat(FlightErrorReason.of((FlightRuntimeException) e)).isEqualTo(FlightErrorReason.READ_FAILURE));
            assertThat(received).hasSize(1);
        }
    }

    @Test
    public void retryTheRestOfASplitAfterTheLastPartitionKey() throws Exception
    {
        Fixtures.Built built = Fixtures.build(FixtureCases().stream().filter(c -> c.name.equals("integer_types")).findFirst().get());
        Split whole = new Split(Long.MIN_VALUE, Long.MAX_VALUE, server.backend.epoch());
        try (Prepared prepared = prepare(SPLIT_QUERY, headers()))
        {
            FlightInfo info = execute(prepared, whole, headers());
            String key = Base64.getEncoder().encodeToString(org.apache.cassandra.utils.ByteBufferUtil.getArray(built.partitionKeys.get(1)));
            FlightInfo rest = execute(prepared, whole, headers(FlightSqlContract.START_AFTER_PARTITION_KEY_HEADER, key));
            List<List<ByteBuffer>> rows = fetch(rest, List.of(org.apache.cassandra.db.marshal.Int32Type.instance), null, headers());
            assertThat(rows).hasSize(built.rows.size() - 2);
            assertThat(rows.get(0).get(0)).isEqualTo(built.rows.get(2).get(0));
            assertThat(fetch(info, List.of(org.apache.cassandra.db.marshal.Int32Type.instance), null, headers())).hasSize(built.rows.size());
        }
    }
}
