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

import java.util.Iterator;
import java.util.List;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.vector.VarCharVector;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.flight.mock.MockBackend;
import org.apache.cassandra.flight.mock.MockFlightSqlServer;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GetTables over a keyspace of {@link CassandraRelevantProperties#TEST_FLIGHT_BURN_TABLES} tables (100,000
 * by default): the server streams them in batches, a name pattern narrows them, and include_schema works
 * for one table.  Tables are made as the server lists them, so the test holds one at a time.
 */
public class FlightCatalogBurnTest
{
    private static final String KEYSPACE = "burn";

    private static TableMetadata burnTable(int i)
    {
        return TableMetadata.builder(KEYSPACE, String.format("t%06d", i))
                            .partitioner(Murmur3Partitioner.instance)
                            .addPartitionKeyColumn("k", Int32Type.instance)
                            .addRegularColumn("v", UTF8Type.instance)
                            .build();
    }

    /** The mock backend with one more keyspace of many tables. */
    private static final class ManyTables extends MockBackend
    {
        private final int count;

        ManyTables(int count)
        {
            super(4, List.of("127.0.0.1:9044"), 1024);
            this.count = count;
        }

        @Override
        public List<String> keyspaces()
        {
            return List.of(KEYSPACE);
        }

        @Override
        public Iterable<TableMetadata> tables(String keyspace)
        {
            return () -> new Iterator<>()
            {
                int next = 0;

                @Override
                public boolean hasNext()
                {
                    return next < count;
                }

                @Override
                public TableMetadata next()
                {
                    return burnTable(next++);
                }
            };
        }

        @Override
        public TableMetadata table(String keyspace, String name)
        {
            return keyspace.equals(KEYSPACE) && name.startsWith("t") ? burnTable(Integer.parseInt(name.substring(1))) : null;
        }
    }

    @Test
    public void getTablesOverManyTables() throws Exception
    {
        DatabaseDescriptor.clientInitialization();
        int count = CassandraRelevantProperties.TEST_FLIGHT_BURN_TABLES.getInt();
        try (MockFlightSqlServer server = new MockFlightSqlServer(Location.forGrpcInsecure("127.0.0.1", 0), "cassandra", "cassandra",
                                                                  4, 1024, List.of("127.0.0.1:9044"), null, null, new ManyTables(count));
             FlightTestClient client = FlightTestClient.plain(server.port()))
        {
            CallOption auth = FlightTestClient.headers("cassandra", "cassandra");
            long started = System.nanoTime();
            FlightInfo info = client.sql.getTables(null, KEYSPACE, null, null, false, auth);
            int rows = 0;
            int batches = 0;
            String last = null;
            try (FlightStream stream = client.sql.getStream(info.getEndpoints().get(0).getTicket(), auth))
            {
                while (stream.next())
                {
                    int batch = stream.getRoot().getRowCount();
                    assertThat(batch).isLessThanOrEqualTo(BulkReadFlightSqlProducer.CATALOG_BATCH_ROWS);
                    if (batch > 0)
                        last = ((VarCharVector) stream.getRoot().getVector("table_name")).getObject(batch - 1).toString();
                    rows += batch;
                    batches++;
                }
            }
            long millis = (System.nanoTime() - started) / 1_000_000;
            assertThat(rows).isEqualTo(count);
            assertThat(batches).isEqualTo((count + BulkReadFlightSqlProducer.CATALOG_BATCH_ROWS - 1) / BulkReadFlightSqlProducer.CATALOG_BATCH_ROWS);
            assertThat(last).isEqualTo(String.format("t%06d", count - 1));
            System.out.println("GetTables listed " + rows + " tables in " + batches + " batches in " + millis + " ms");

            String one = String.format("t%06d", count / 2);
            assertThat(client.column(client.sql.getTables(null, KEYSPACE, one, null, true, auth), "table_name", auth)).containsExactly(one);
            assertThat(client.rows(client.sql.getTables(null, KEYSPACE, "t00001_", null, false, auth), auth)).isEqualTo(Math.min(10, Math.max(0, count - 10)));
        }
    }
}
