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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.virtual.SystemViewsKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.flight.mock.MockSystemViews;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.assertj.core.api.Assertions.assertThat;

/** system_views.bulk_read_splits, range_replicas and the flight_sql_port column on one node. */
public class BulkReadSystemViewsTest extends CQLTester
{
    @BeforeClass
    public static void registerViews()
    {
        VirtualKeyspaceRegistry.instance.register(SystemViewsKeyspace.instance);
    }

    private UntypedResultSet splits(String table, String extra) throws Throwable
    {
        return execute("SELECT * FROM system_views.bulk_read_splits WHERE keyspace_name = ? AND table_name = ?" + extra, keyspace(), table);
    }

    private static void assertCoversRing(UntypedResultSet rows)
    {
        long expected = Long.MIN_VALUE;
        int id = 0;
        for (UntypedResultSet.Row row : rows)
        {
            assertThat(row.getInt("split_id")).isEqualTo(id++);
            assertThat(row.getLong("range_start")).isEqualTo(expected);
            expected = row.getLong("range_end");
        }
        assertThat(expected).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    public void splitPlanOfOneTable() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        for (int i = 0; i < 2000; i++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, "value " + i);
        flush();

        UntypedResultSet plan = splits(table, "");
        assertThat(plan.size()).isEqualTo(1);
        assertCoversRing(plan);
        UntypedResultSet.Row row = plan.one();
        assertThat(row.getList("replicas", org.apache.cassandra.db.marshal.UTF8Type.instance))
        .containsExactly("127.0.0.1:" + DatabaseDescriptor.getFlightSqlPort());
        assertThat(row.getLong("epoch")).isEqualTo(ClusterMetadata.current().epoch.getEpoch());
        assertThat(row.getLong("estimated_rows")).isBetween(1900L, 2100L);
        assertThat(row.getLong("estimated_bytes")).isPositive();

        long bytes = row.getLong("estimated_bytes");
        UntypedResultSet small = splits(table, " AND target_split_bytes = " + (bytes / 10));
        assertThat(small.size()).isBetween(10, 12);
        assertCoversRing(small);
        assertThat(small.iterator().next().getLong("target_split_bytes")).isEqualTo(bytes / 10);

        // The 100,000 split cap is covered by BulkReadSplitPlannerTest; a plan that big is over the read size
        // threshold of the test configuration.
        UntypedResultSet many = splits(table, " AND target_split_bytes = " + Math.max(1, bytes / 2000));
        assertThat(many.size()).isBetween(2000, 2200);
        assertCoversRing(many);

        String dc = DatabaseDescriptor.getLocalDataCenter();
        assertThat(splits(table, " AND datacenter = '" + dc + "'").one().getList("replicas", org.apache.cassandra.db.marshal.UTF8Type.instance)).hasSize(1);
        assertThat(splits(table, " AND datacenter = 'nowhere'").one().getList("replicas", org.apache.cassandra.db.marshal.UTF8Type.instance)).isEmpty();
    }

    @Test
    public void unknownAndLocalTablesHaveNoPlan() throws Throwable
    {
        assertThat(execute("SELECT * FROM system_views.bulk_read_splits WHERE keyspace_name = ? AND table_name = 'missing'", keyspace()).size()).isZero();
        assertThat(execute("SELECT * FROM system_views.bulk_read_splits").size()).isZero();
        assertThat(execute("SELECT * FROM system_views.bulk_read_splits WHERE keyspace_name = 'system' AND table_name = 'local'").size()).isZero();
    }

    @Test
    public void rangeReplicas() throws Throwable
    {
        UntypedResultSet rows = execute("SELECT * FROM system_views.range_replicas WHERE keyspace_name = ?", keyspace());
        assertThat(rows.size()).isGreaterThanOrEqualTo(1);
        long expected = Long.MIN_VALUE;
        for (UntypedResultSet.Row row : rows)
        {
            assertThat(row.getLong("range_start")).isEqualTo(expected);
            expected = row.getLong("range_end");
            assertThat(row.getList("replicas", org.apache.cassandra.db.marshal.UTF8Type.instance)).isNotEmpty();
        }
        assertThat(expected).isEqualTo(Long.MAX_VALUE);
        assertThat(execute("SELECT * FROM system_views.range_replicas WHERE keyspace_name = 'system'").size()).isZero();
    }

    @Test
    public void flightSqlPortColumn() throws Throwable
    {
        UntypedResultSet rows = execute("SELECT flight_sql_port FROM system_views.cluster_metadata_directory");
        assertThat(rows.size()).isGreaterThanOrEqualTo(1);
        assertThat(rows.one().has("flight_sql_port")).isFalse(); // start_flight_sql is false here
    }

    @Test
    public void theMockServesTheSameColumns()
    {
        assertSameColumns(MockSystemViews.bulkReadSplits(), Schema.instance.getTableMetadata("system_views", "bulk_read_splits"));
        assertSameColumns(MockSystemViews.rangeReplicas(), Schema.instance.getTableMetadata("system_views", "range_replicas"));
    }

    private static void assertSameColumns(TableMetadata mock, TableMetadata node)
    {
        List<String> mockColumns = new java.util.ArrayList<>();
        List<String> nodeColumns = new java.util.ArrayList<>();
        for (ColumnMetadata c : mock.columns())
            mockColumns.add(c.kind + " " + c.name + ' ' + c.type.asCQL3Type() + ' ' + c.position());
        for (ColumnMetadata c : node.columns())
            nodeColumns.add(c.kind + " " + c.name + ' ' + c.type.asCQL3Type() + ' ' + c.position());
        assertThat(nodeColumns).containsExactlyInAnyOrderElementsOf(mockColumns);
    }
}
