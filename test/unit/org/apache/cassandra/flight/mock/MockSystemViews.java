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

import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The shape of system_views.bulk_read_splits and system_views.range_replicas, as the mock serves them.
 * A server test checks that the node's virtual tables have the same columns.
 */
public final class MockSystemViews
{
    public static final String KEYSPACE = "system_views";

    private MockSystemViews()
    {
    }

    public static TableMetadata bulkReadSplits()
    {
        return TableMetadata.builder(KEYSPACE, "bulk_read_splits")
                            .kind(TableMetadata.Kind.VIRTUAL)
                            .partitioner(new LocalPartitioner(CompositeType.getInstance(UTF8Type.instance, UTF8Type.instance)))
                            .addPartitionKeyColumn("keyspace_name", UTF8Type.instance)
                            .addPartitionKeyColumn("table_name", UTF8Type.instance)
                            .addClusteringColumn("split_id", Int32Type.instance)
                            .addRegularColumn("range_start", LongType.instance)
                            .addRegularColumn("range_end", LongType.instance)
                            .addRegularColumn("replicas", ListType.getInstance(UTF8Type.instance, false))
                            .addRegularColumn("estimated_bytes", LongType.instance)
                            .addRegularColumn("estimated_rows", LongType.instance)
                            .addRegularColumn("epoch", LongType.instance)
                            .addRegularColumn("target_split_bytes", LongType.instance)
                            .addRegularColumn("datacenter", UTF8Type.instance)
                            .build();
    }

    public static TableMetadata rangeReplicas()
    {
        return TableMetadata.builder(KEYSPACE, "range_replicas")
                            .kind(TableMetadata.Kind.VIRTUAL)
                            .partitioner(new LocalPartitioner(UTF8Type.instance))
                            .addPartitionKeyColumn("keyspace_name", UTF8Type.instance)
                            .addClusteringColumn("range_start", LongType.instance)
                            .addRegularColumn("range_end", LongType.instance)
                            .addRegularColumn("replicas", ListType.getInstance(UTF8Type.instance, false))
                            .addRegularColumn("epoch", LongType.instance)
                            .build();
    }
}
