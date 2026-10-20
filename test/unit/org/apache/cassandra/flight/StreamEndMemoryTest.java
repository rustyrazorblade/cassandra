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

import java.util.function.Consumer;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.util.TableRef;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.virtual.SystemViewsKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;

import io.grpc.netty.NettyServerBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Each stream of the node's producer frees its Arrow memory before it tells the client it has ended:
 * the catalog calls, GetSqlInfo, a virtual table read and a table read.
 */
public class StreamEndMemoryTest extends CQLTester
{
    private static BufferAllocator allocator;
    private static BulkReadStage stage;
    private static StreamEndMemoryCheck check;
    private static FlightServer server;
    private static FlightTestClient client;

    @BeforeClass
    public static void startFlight() throws Exception
    {
        requireAuthentication();
        requireNetwork();
        VirtualKeyspaceRegistry.instance.register(SystemViewsKeyspace.instance);
        PlacementHistory.instance();
        allocator = new RootAllocator();
        stage = new BulkReadStage(2);
        check = new StreamEndMemoryCheck(new BulkReadFlightSqlProducer(allocator, new CassandraBackend(stage)), allocator);
        FlightRequestInterceptor requests = new FlightRequestInterceptor(new CassandraLogin());
        ErrorStatusInterceptor errors = new ErrorStatusInterceptor();
        Consumer<NettyServerBuilder> interceptors = builder -> builder.intercept(errors).intercept(requests);
        server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), check)
                             .transportHint("grpc.builderConsumer", interceptors)
                             .build()
                             .start();
        client = FlightTestClient.plain(server.getPort());
    }

    @AfterClass
    public static void stopFlight() throws Exception
    {
        client.close();
        server.shutdown();
        server.awaitTermination();
        server.close();
        stage.shutdown();
        allocator.close();
    }

    @Before
    public void superUser()
    {
        useSuperUser();
        check.failures.clear();
    }

    private static CallOption superuser()
    {
        return FlightTestClient.headers("cassandra", "cassandra");
    }

    @Test
    public void catalogCalls() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        client.rows(client.sql.getCatalogs(superuser()), superuser());
        client.rows(client.sql.getSchemas(null, keyspace(), superuser()), superuser());
        client.rows(client.sql.getTables(null, keyspace(), null, null, false, superuser()), superuser());
        client.rows(client.sql.getTables(null, keyspace(), table, null, true, superuser()), superuser());
        client.rows(client.sql.getTableTypes(superuser()), superuser());
        client.rows(client.sql.getPrimaryKeys(TableRef.of(null, keyspace(), table), superuser()), superuser());
        client.rows(client.sql.getImportedKeys(TableRef.of(null, keyspace(), table), superuser()), superuser());
        client.sqlInfo(superuser());
        assertThat(check.failures).isEmpty();
    }

    @Test
    public void virtualTableRead() throws Exception
    {
        FlightInfo info = client.sql.execute("SELECT name FROM system_views.settings WHERE name = 'start_flight_sql'", superuser());
        assertThat(client.rows(info, superuser())).isEqualTo(1);
        assertThat(check.failures).isEmpty();
    }

    @Test
    public void tableRead() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare("SELECT v FROM " + keyspace() + '.' + table
                                                                        + " WHERE token(k) > ? AND token(k) <= ?", superuser());
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((BigIntVector) params.getVector(0)).setSafe(0, Long.MIN_VALUE);
            ((BigIntVector) params.getVector(1)).setSafe(0, Long.MAX_VALUE);
            params.setRowCount(1);
            prepared.setParameters(params);
            FlightInfo info = prepared.execute(superuser());
            assertThat(client.rows(info, superuser())).isEqualTo(10);
        }
        prepared.close(superuser());
        assertThat(check.failures).isEmpty();
    }
}
