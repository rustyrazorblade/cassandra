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

import java.util.List;
import java.util.Map;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.util.TableRef;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.auth.AuthCacheService;
import org.apache.cassandra.auth.Roles;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.service.CassandraDaemon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The node's Flight SQL server: logins, permission checks, GetSqlInfo, catalog calls and prepared statements. */
public class FlightSqlServiceTest extends CQLTester
{
    private static FlightSqlService service;
    private static FlightTestClient client;

    @BeforeClass
    public static void startFlight() throws Exception
    {
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        requireAuthentication();
        requireNetwork();
        org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry.instance.register(org.apache.cassandra.db.virtual.SystemViewsKeyspace.instance);
        assertThat(DatabaseDescriptor.startFlightSql()).as("off by default").isFalse();
        assertThat(CassandraDaemon.getInstanceForTesting().flightSqlService()).isNull();
        assertThat(threadNames()).noneMatch(n -> n.startsWith(BulkReadStage.NAME) || n.startsWith(FlightSqlService.REQUEST_STAGE));

        DatabaseDescriptor.setFlightSqlPort(FlightTestClient.freePort());
        service = FlightSqlService.start(null);
        client = FlightTestClient.plain(service.port());
    }

    @AfterClass
    public static void stopFlight() throws Exception
    {
        client.close();
        service.stop();
    }

    private static List<String> threadNames()
    {
        return Thread.getAllStackTraces().keySet().stream().map(Thread::getName).collect(java.util.stream.Collectors.toList());
    }

    private static CallOption superuser(String... extra)
    {
        return FlightTestClient.headers("cassandra", "cassandra", extra);
    }

    private static void assertReason(Runnable call, FlightErrorReason reason)
    {
        assertThatThrownBy(call::run).isInstanceOf(FlightRuntimeException.class)
                                     .satisfies(e -> assertThat(FlightErrorReason.of((FlightRuntimeException) e))
                                                     .as(e.getMessage()).isEqualTo(reason));
    }

    @Before
    public void superUser()
    {
        useSuperUser();
    }

    @Test
    public void defaults()
    {
        org.apache.cassandra.config.Config config = new org.apache.cassandra.config.Config();
        assertThat(config.start_flight_sql).isFalse();
        // 9043 is the Cassandra Sidecar's port.
        assertThat(config.flight_sql_port).isEqualTo(9044);
        assertThat(config.concurrent_bulk_reads).isNull();
    }

    @Test
    public void bulkReadStageIsAFixedPool()
    {
        assertThat(service.stage().threads).isEqualTo(DatabaseDescriptor.getConcurrentBulkReads());
        assertThat(DatabaseDescriptor.getConcurrentBulkReads()).isBetween(2, 8);
        assertThat(service.stage().freeSlots()).isEqualTo(service.stage().threads);
    }

    @Test
    public void passwordLogin() throws Exception
    {
        assertThat(client.rows(client.sql.getCatalogs(superuser()), superuser())).isZero();
        assertReason(() -> client.sql.getCatalogs(FlightTestClient.headers("cassandra", "wrong")), FlightErrorReason.UNAUTHENTICATED);
        assertReason(() -> client.sql.getCatalogs(FlightTestClient.headers(null, null)), FlightErrorReason.UNAUTHENTICATED);
        assertReason(() -> client.sql.getCatalogs(superuser(FlightSqlContract.CONTRACT_VERSION_HEADER, "2")), FlightErrorReason.UNSUPPORTED);

        java.util.Optional<org.apache.arrow.flight.grpc.CredentialCallOption> bearer = client.client.authenticateBasicToken("cassandra", "cassandra");
        assertThat(bearer).isPresent();
        assertThat(client.rows(client.sql.getCatalogs(bearer.get()), bearer.get())).isZero();
    }

    @Test
    public void sqlInfo() throws Exception
    {
        Map<Integer, String> info = client.sqlInfo(superuser());
        assertThat(info.get(FlightSqlContract.SQL_INFO_SUPPORTED_CONTRACT_VERSIONS)).isEqualTo("[\"1\"]");
        assertThat(info.get(FlightSqlContract.SQL_INFO_FEATURES)).isEqualTo("[\"prepared_statements\"]");
        assertThat(info.get(FlightSqlContract.SQL_INFO_PARTITIONER)).isEqualTo("org.apache.cassandra.dht.Murmur3Partitioner");
        assertThat(info.get(FlightSqlContract.SQL_INFO_BULK_READ_SLOTS)).isEqualTo(Integer.toString(DatabaseDescriptor.getConcurrentBulkReads()));
        // only the operators this node serves: no CONTAINS, CONTAINS KEY or map element yet
        assertThat(info.get(FlightSqlContract.SQL_INFO_PUSHED_FILTER_OPERATORS)).isEqualTo("[\"=\",\"<\",\"<=\",\">\",\">=\",\"IN\"]");
    }

    @Test
    public void catalogCalls() throws Exception
    {
        String table = createTable("CREATE TABLE %s (a int, b text, c int, v int, PRIMARY KEY ((a, b), c))");
        assertThat(client.column(client.sql.getSchemas(null, keyspace(), superuser()), "db_schema_name", superuser())).containsExactly(keyspace());
        assertThat(client.column(client.sql.getSchemas(null, "system\\_v%", superuser()), "db_schema_name", superuser()))
        .contains("system_views", "system_virtual_schema");
        assertThat(client.column(client.sql.getTables(null, keyspace(), table, null, false, superuser()), "table_name", superuser()))
        .containsExactly(table);
        assertThat(client.column(client.sql.getTables(null, "system_views", "settings", null, false, superuser()), "table_type", superuser()))
        .containsExactly("VIRTUAL TABLE");
        assertThat(client.column(client.sql.getPrimaryKeys(TableRef.of(null, keyspace(), table), superuser()), "column_name", superuser()))
        .containsExactly("a", "b", "c");
        assertThat(client.rows(client.sql.getImportedKeys(TableRef.of(null, keyspace(), table), superuser()), superuser())).isZero();
    }

    @Test
    public void preparedStatements() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, m map<text, int>)");
        String sql = "SELECT \"v\", token(\"k\") FROM \"" + keyspace() + "\".\"" + table + "\" WHERE token(\"k\") > ? AND token(\"k\") <= ? AND \"v\" = ?";
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare(sql, superuser());
        assertThat(prepared.getResultSetSchema().getFields()).extracting(Field::getName).containsExactly("v", "system.token(k)");
        assertThat(prepared.getParameterSchema().getFields()).hasSize(3);
        assertThat(client.sql.getExecuteSchema(sql, superuser()).getSchema()).isEqualTo(prepared.getResultSetSchema());
        prepared.close(superuser());

        assertReason(() -> client.sql.prepare(sql + " ORDER BY \"k\"", superuser()), FlightErrorReason.UNSUPPORTED);
        assertReason(() -> client.sql.prepare(sql.replace("AND \"v\" = ?", "AND \"v\" = 'a' OR \"v\" = 'b'"), superuser()), FlightErrorReason.UNSUPPORTED);

        execute("CREATE MATERIALIZED VIEW " + keyspace() + ".mv AS SELECT * FROM " + keyspace() + '.' + table
                + " WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        assertReason(() -> client.sql.prepare("SELECT k FROM " + keyspace() + ".mv WHERE token(v) > ? AND token(v) <= ?", superuser()),
                     FlightErrorReason.UNSUPPORTED);
    }

    @Test
    public void readsTableDataThroughTheTicket() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 10)");
        execute("INSERT INTO %s (k, v) VALUES (2, 20)");
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare("SELECT v FROM " + keyspace() + '.' + table
                                                                        + " WHERE token(k) > ? AND token(k) <= ?", superuser());
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((org.apache.arrow.vector.BigIntVector) params.getVector(0)).setSafe(0, Long.MIN_VALUE);
            ((org.apache.arrow.vector.BigIntVector) params.getVector(1)).setSafe(0, Long.MAX_VALUE);
            params.setRowCount(1);
            prepared.setParameters(params);
            FlightInfo info = prepared.execute(superuser());
            assertThat(client.rows(info, superuser())).isEqualTo(2);
        }
        prepared.close(superuser());
    }

    @Test
    public void virtualTablesAreReadAsCql() throws Exception
    {
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare("SELECT name, value FROM system_views.settings WHERE name = ?", superuser());
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((VarCharVector) params.getVector(0)).setSafe(0, "flight_sql_port".getBytes());
            params.setRowCount(1);
            prepared.setParameters(params);
            FlightInfo info = prepared.execute(superuser());
            assertThat(client.column(info, "value", superuser())).containsExactly(Integer.toString(DatabaseDescriptor.getFlightSqlPort()));
        }
        prepared.close(superuser());
        FlightInfo plain = client.sql.execute("SELECT name FROM system_views.settings WHERE name = 'start_flight_sql'", superuser());
        assertThat(client.column(plain, "name", superuser())).containsExactly("start_flight_sql");
    }

    @Test
    public void planThroughFlightAndStaleReplicas() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        FlightSqlClient.PreparedStatement plan = client.sql.prepare("SELECT range_start, range_end, epoch FROM system_views.bulk_read_splits "
                                                                    + "WHERE keyspace_name = ? AND table_name = ?", superuser());
        long epoch;
        try (VectorSchemaRoot params = VectorSchemaRoot.create(plan.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((VarCharVector) params.getVector(0)).setSafe(0, keyspace().getBytes());
            ((VarCharVector) params.getVector(1)).setSafe(0, table.getBytes());
            params.setRowCount(1);
            plan.setParameters(params);
            FlightInfo info = plan.execute(superuser());
            try (org.apache.arrow.flight.FlightStream stream = client.sql.getStream(info.getEndpoints().get(0).getTicket(), superuser()))
            {
                assertThat(stream.next()).isTrue();
                assertThat(stream.getRoot().getRowCount()).isEqualTo(1);
                assertThat(((org.apache.arrow.vector.BigIntVector) stream.getRoot().getVector("range_start")).get(0)).isEqualTo(Long.MIN_VALUE);
                epoch = ((org.apache.arrow.vector.BigIntVector) stream.getRoot().getVector("epoch")).get(0);
            }
        }
        plan.close(superuser());

        FlightSqlClient.PreparedStatement split = client.sql.prepare("SELECT v FROM " + keyspace() + '.' + table
                                                                     + " WHERE token(k) > ? AND token(k) <= ?", superuser());
        try (VectorSchemaRoot params = VectorSchemaRoot.create(split.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            ((org.apache.arrow.vector.BigIntVector) params.getVector(0)).setSafe(0, Long.MIN_VALUE);
            ((org.apache.arrow.vector.BigIntVector) params.getVector(1)).setSafe(0, Long.MAX_VALUE);
            params.setRowCount(1);
            split.setParameters(params);
            // The plan's own epoch is current; an epoch from before the keyspace existed is stale.
            split.execute(superuser(FlightSqlContract.PLAN_EPOCH_HEADER, Long.toString(epoch)));
            assertReason(() -> split.execute(superuser(FlightSqlContract.PLAN_EPOCH_HEADER, "1")), FlightErrorReason.STALE_REPLICAS);
            assertReason(() -> split.execute(superuser(FlightSqlContract.PLAN_EPOCH_HEADER, "x")), FlightErrorReason.UNSUPPORTED);
        }
        split.close(superuser());
    }

    @Test
    public void selectPermissionIsChecked() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        executeNet("CREATE ROLE IF NOT EXISTS reader WITH password = 'reader' AND LOGIN = true");
        Roles.cache.invalidate();
        String sql = "SELECT v FROM " + keyspace() + '.' + table + " WHERE token(k) > ? AND token(k) <= ?";
        CallOption reader = FlightTestClient.headers("reader", "reader");
        assertReason(() -> client.sql.prepare(sql, reader), FlightErrorReason.UNAUTHORIZED);
        executeNet("GRANT SELECT ON " + keyspace() + '.' + table + " TO reader");
        AuthCacheService.instance.invalidateCaches();
        client.sql.prepare(sql, reader).close(reader);
    }

    @Test
    public void unmaskIsNeededForMaskedColumns() throws Exception
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, secret text MASKED WITH DEFAULT)");
        executeNet("CREATE ROLE IF NOT EXISTS masked_reader WITH password = 'masked' AND LOGIN = true");
        executeNet("GRANT SELECT ON " + keyspace() + '.' + table + " TO masked_reader");
        AuthCacheService.instance.invalidateCaches();
        CallOption reader = FlightTestClient.headers("masked_reader", "masked");
        String range = " FROM " + keyspace() + '.' + table + " WHERE token(k) > ? AND token(k) <= ?";
        client.sql.prepare("SELECT v" + range, reader).close(reader);
        assertReason(() -> client.sql.prepare("SELECT secret" + range, reader), FlightErrorReason.UNAUTHORIZED);
        executeNet("GRANT UNMASK ON " + keyspace() + '.' + table + " TO masked_reader");
        AuthCacheService.instance.invalidateCaches();
        client.sql.prepare("SELECT secret" + range, reader).close(reader);
    }

    @Test
    public void clientAddressIsCheckedAgainstTheRoleCidrs() throws Exception
    {
        org.apache.cassandra.auth.AuthTestUtils.insertCidrsMappings(Map.of("elsewhere", List.of(org.apache.cassandra.cql3.CIDR.getInstance("10.0.0.0/8")),
                                                                          "loopback", List.of(org.apache.cassandra.cql3.CIDR.getInstance("127.0.0.0/8"))));
        executeNet("CREATE ROLE IF NOT EXISTS remote_only WITH password = 'p' AND LOGIN = true AND ACCESS FROM CIDRS {'elsewhere'}");
        executeNet("CREATE ROLE IF NOT EXISTS local_only WITH password = 'p' AND LOGIN = true AND ACCESS FROM CIDRS {'loopback'}");
        AuthCacheService.instance.invalidateCaches();
        assertReason(() -> client.sql.getCatalogs(FlightTestClient.headers("remote_only", "p")), FlightErrorReason.UNAUTHORIZED);
        assertThat(client.rows(client.sql.getCatalogs(FlightTestClient.headers("local_only", "p")), FlightTestClient.headers("local_only", "p"))).isZero();
    }
}
