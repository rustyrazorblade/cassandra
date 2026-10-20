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
package org.apache.cassandra.db.virtual;

import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.flight.BulkReadException;
import org.apache.cassandra.flight.BulkReadSplitPlanner;
import org.apache.cassandra.flight.BulkReadSplits;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;

/**
 * system_views.range_replicas: for each keyspace, its read placement: each token range (range_start,
 * range_end] with the Flight SQL addresses of its full replicas, from one cluster metadata snapshot whose
 * epoch every row carries.  A range that wraps around the ring is shown as two rows.
 */
public final class RangeReplicasTable extends AbstractVirtualTable
{
    public static final String TABLE_NAME = "range_replicas";
    private static final String KEYSPACE_NAME = "keyspace_name";
    private static final String RANGE_START = "range_start";
    private static final String RANGE_END = "range_end";
    private static final String REPLICAS = "replicas";
    private static final String EPOCH = "epoch";

    RangeReplicasTable(String keyspace)
    {
        super(TableMetadata.builder(keyspace, TABLE_NAME)
                           .comment("token ranges of each keyspace with their replicas")
                           .kind(TableMetadata.Kind.VIRTUAL)
                           .partitioner(new LocalPartitioner(UTF8Type.instance))
                           .addPartitionKeyColumn(KEYSPACE_NAME, UTF8Type.instance)
                           .addClusteringColumn(RANGE_START, LongType.instance)
                           .addRegularColumn(RANGE_END, LongType.instance)
                           .addRegularColumn(REPLICAS, ListType.getInstance(UTF8Type.instance, false))
                           .addRegularColumn(EPOCH, LongType.instance)
                           .build());
    }

    @Override
    public DataSet data()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        SimpleDataSet result = new SimpleDataSet(metadata());
        for (KeyspaceMetadata keyspace : metadata.schema.getKeyspaces())
            add(result, metadata, keyspace);
        return result;
    }

    @Override
    public DataSet data(DecoratedKey partitionKey)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        SimpleDataSet result = new SimpleDataSet(metadata());
        KeyspaceMetadata keyspace = metadata.schema.getKeyspaces().getNullable(UTF8Type.instance.compose(partitionKey.getKey()));
        if (keyspace != null)
            add(result, metadata, keyspace);
        return result;
    }

    private void add(SimpleDataSet result, ClusterMetadata metadata, KeyspaceMetadata keyspace)
    {
        if (keyspace.params.replication.klass.equals(LocalStrategy.class) || keyspace.params.replication.isMeta())
            return;
        List<BulkReadSplitPlanner.PlacementRange> ranges;
        try
        {
            ranges = BulkReadSplits.placement(metadata, keyspace);
        }
        catch (BulkReadException e)
        {
            return;
        }
        long epoch = metadata.epoch.getEpoch();
        for (BulkReadSplitPlanner.PlacementRange range : ranges)
        {
            List<String> replicas = new ArrayList<>(range.replicas.size());
            range.replicas.forEach(r -> replicas.add(r.address));
            result.row(keyspace.name, range.start)
                  .column(RANGE_END, range.end)
                  .column(REPLICAS, replicas)
                  .column(EPOCH, epoch);
        }
    }
}
