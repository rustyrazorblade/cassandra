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

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.Consumer;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.flight.ErrorStatusInterceptor;
import org.apache.cassandra.flight.FlightRequestInterceptor;
import org.apache.cassandra.flight.FlightTestClient;
import org.apache.cassandra.flight.StreamEndMemoryCheck;

import io.grpc.netty.NettyServerBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Each stream of the mock server frees its Arrow memory before it tells the client it has ended or failed. */
public class MockStreamEndMemoryTest
{
    private static BufferAllocator allocator;
    private static StreamEndMemoryCheck check;
    private static FlightServer server;
    private static FlightTestClient client;

    @BeforeClass
    public static void start() throws Exception
    {
        DatabaseDescriptor.clientInitialization();
        allocator = new RootAllocator();
        MockBackend backend = new MockBackend(4, List.of("127.0.0.1:9044"), 1);
        check = new StreamEndMemoryCheck(new MockFlightSqlServer.MockProducer(allocator, backend), allocator);
        FlightRequestInterceptor requests = new FlightRequestInterceptor(new MockFlightSqlServer.FixedLogin("cassandra", "cassandra"));
        ErrorStatusInterceptor errors = new ErrorStatusInterceptor();
        Consumer<NettyServerBuilder> interceptors = builder -> builder.intercept(errors).intercept(requests);
        server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), check)
                             .transportHint("grpc.builderConsumer", interceptors)
                             .build()
                             .start();
        client = FlightTestClient.plain(server.getPort());
    }

    @AfterClass
    public static void stop() throws Exception
    {
        client.close();
        server.shutdown();
        server.awaitTermination();
        server.close();
        allocator.close();
    }

    @Before
    public void clear()
    {
        check.failures.clear();
    }

    private static CallOption headers(String... extra)
    {
        return FlightTestClient.headers("cassandra", "cassandra", extra);
    }

    private FlightInfo execute(FlightSqlClient.PreparedStatement prepared)
    {
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((BigIntVector) params.getVector(0)).setSafe(0, Long.MIN_VALUE);
            ((BigIntVector) params.getVector(1)).setSafe(0, Long.MAX_VALUE);
            params.setRowCount(1);
            prepared.setParameters(params);
            return prepared.execute(headers());
        }
    }

    @Test
    public void tableRead() throws Exception
    {
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare("SELECT \"k\", \"i32\" FROM \"fixtures\".\"integer_types\" "
                                                                        + "WHERE token(\"k\") > ? AND token(\"k\") <= ?", headers());
        FlightInfo info = execute(prepared);
        assertThat(client.rows(info, headers())).isEqualTo(4);
        assertThatThrownBy(() -> client.rows(info, headers(MockFlightSqlServer.INJECT_HEADER, MockFlightSqlServer.FAIL_MID_STREAM)))
        .isInstanceOf(FlightRuntimeException.class);
        prepared.close(headers());
        assertThat(check.failures).isEmpty();
    }

    @Test
    public void virtualTableRead() throws Exception
    {
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare("SELECT \"range_start\" FROM \"system_views\".\"bulk_read_splits\" "
                                                                        + "WHERE \"keyspace_name\" = ? AND \"table_name\" = ?", headers());
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((VarCharVector) params.getVector(0)).setSafe(0, "fixtures".getBytes(StandardCharsets.UTF_8));
            ((VarCharVector) params.getVector(1)).setSafe(0, "integer_types".getBytes(StandardCharsets.UTF_8));
            params.setRowCount(1);
            prepared.setParameters(params);
            assertThat(client.rows(prepared.execute(headers()), headers())).isEqualTo(4);
        }
        prepared.close(headers());
        assertThat(check.failures).isEmpty();
    }

    @Test
    public void catalogCalls() throws Exception
    {
        client.rows(client.sql.getTables(null, "fixtures", null, null, true, headers()), headers());
        client.rows(client.sql.getSchemas(null, null, headers()), headers());
        assertThat(check.failures).isEmpty();
    }
}
