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

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.EmptyIterators;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.flight.BulkReadException;
import org.apache.cassandra.flight.BulkReadSplitPlanner;
import org.apache.cassandra.flight.BulkReadSplits;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * system_views.bulk_read_splits: the server's split plan for a bulk read of one table.  Each row is one
 * split, a token range (range_start, range_end] with its replicas' Flight SQL addresses, preferred first.
 * Splits are about {@code target_split_bytes} of data each when the query restricts it.  Otherwise the
 * plan aims at three splits for each bulk read slot of the replicas in the plan, with splits of 4 MiB to
 * 1 GiB (see {@link org.apache.cassandra.flight.BulkReadSplitPlanner}).  A {@code datacenter}
 * restriction keeps only that datacenter's replicas.  A plan never has more than
 * 100,000 splits and is made from one cluster metadata snapshot, whose epoch every row carries.  A query
 * must name the keyspace and the table.
 */
public final class BulkReadSplitsTable extends AbstractVirtualTable
{
    public static final String TABLE_NAME = "bulk_read_splits";
    private static final String KEYSPACE_NAME = "keyspace_name";
    private static final String TABLE = "table_name";
    private static final String SPLIT_ID = "split_id";
    private static final String RANGE_START = "range_start";
    private static final String RANGE_END = "range_end";
    private static final String REPLICAS = "replicas";
    private static final String ESTIMATED_BYTES = "estimated_bytes";
    private static final String ESTIMATED_ROWS = "estimated_rows";
    private static final String EPOCH = "epoch";
    private static final String TARGET_SPLIT_BYTES = "target_split_bytes";
    private static final String DATACENTER = "datacenter";

    BulkReadSplitsTable(String keyspace)
    {
        super(TableMetadata.builder(keyspace, TABLE_NAME)
                           .comment("bulk read split plan of a table")
                           .kind(TableMetadata.Kind.VIRTUAL)
                           .partitioner(new LocalPartitioner(CompositeType.getInstance(UTF8Type.instance, UTF8Type.instance)))
                           .addPartitionKeyColumn(KEYSPACE_NAME, UTF8Type.instance)
                           .addPartitionKeyColumn(TABLE, UTF8Type.instance)
                           .addClusteringColumn(SPLIT_ID, Int32Type.instance)
                           .addRegularColumn(RANGE_START, LongType.instance)
                           .addRegularColumn(RANGE_END, LongType.instance)
                           .addRegularColumn(REPLICAS, ListType.getInstance(UTF8Type.instance, false))
                           .addRegularColumn(ESTIMATED_BYTES, LongType.instance)
                           .addRegularColumn(ESTIMATED_ROWS, LongType.instance)
                           .addRegularColumn(EPOCH, LongType.instance)
                           .addRegularColumn(TARGET_SPLIT_BYTES, LongType.instance)
                           .addRegularColumn(DATACENTER, UTF8Type.instance)
                           .build());
    }

    @Override
    public DataSet data()
    {
        // Planning every table of the cluster is not offered; a query must name the keyspace and the table.
        return new SimpleDataSet(metadata());
    }

    @Override
    public UnfilteredPartitionIterator select(DecoratedKey partitionKey, ClusteringIndexFilter clusteringIndexFilter,
                                              ColumnFilter columnFilter, RowFilter rowFilter, DataLimits limits)
    {
        ByteBuffer[] key = ((CompositeType) metadata().partitionKeyType).split(partitionKey.getKey());
        String keyspaceName = UTF8Type.instance.compose(key[0]);
        String tableName = UTF8Type.instance.compose(key[1]);
        Long target = null;
        String datacenter = null;
        for (RowFilter.Expression e : rowFilter.getExpressions())
        {
            String column = e.column().name.toString();
            if (column.equals(TARGET_SPLIT_BYTES) && e.operator() == Operator.EQ)
                target = LongType.instance.compose(e.getIndexValue());
            else if (column.equals(DATACENTER) && e.operator() == Operator.EQ)
                datacenter = UTF8Type.instance.compose(e.getIndexValue());
        }

        ClusterMetadata metadata = ClusterMetadata.current();
        KeyspaceMetadata keyspace = metadata.schema.getKeyspaces().getNullable(keyspaceName);
        TableMetadata table = keyspace == null ? null : keyspace.getTableNullable(tableName);
        if (table == null)
            return EmptyIterators.unfilteredPartition(metadata());

        List<BulkReadSplitPlanner.Split> splits;
        try
        {
            splits = BulkReadSplits.plan(metadata, keyspace, table, target, datacenter);
        }
        catch (BulkReadException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
        long epoch = metadata.epoch.getEpoch();
        SimpleDataSet result = new SimpleDataSet(metadata());
        for (BulkReadSplitPlanner.Split split : splits)
        {
            result.row(keyspaceName, tableName, split.id)
                  .column(RANGE_START, split.start)
                  .column(RANGE_END, split.end)
                  .column(REPLICAS, split.replicas)
                  .column(ESTIMATED_BYTES, split.estimatedBytes)
                  .column(ESTIMATED_ROWS, split.estimatedRows)
                  .column(EPOCH, epoch)
                  .column(TARGET_SPLIT_BYTES, target)
                  .column(DATACENTER, datacenter);
        }
        Partition partition = result.getPartition(partitionKey);
        if (partition == null)
            return EmptyIterators.unfilteredPartition(metadata());
        return new SingletonUnfilteredPartitionIterator(partition.toRowIterator(metadata(), clusteringIndexFilter, columnFilter, currentTimeMillis()));
    }
}
