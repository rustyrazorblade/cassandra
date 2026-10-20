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

import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.flight.BulkReadSplitPlanner.PlacementRange;
import org.apache.cassandra.flight.BulkReadSplitPlanner.Replica;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The bulk read split plan of a table and the {@code stale_replicas} check, both from one
 * {@link ClusterMetadata} snapshot.
 */
public final class BulkReadSplits
{
    private static final double RING = Math.pow(2, 64);

    private BulkReadSplits()
    {
    }

    /** The read placement of the keyspace, as non-wrapping Murmur3 ranges in token order, with full replicas only. */
    public static List<PlacementRange> placement(ClusterMetadata metadata, KeyspaceMetadata keyspace)
    {
        if (!(metadata.partitioner instanceof Murmur3Partitioner))
            throw BulkReadException.unsupported("Bulk reads plan splits only with Murmur3Partitioner");
        DataPlacement placement = metadata.placement(keyspace.params.replication);
        if (placement == null || placement.reads.isEmpty())
            throw BulkReadException.unsupported("Keyspace " + keyspace.name + " has no token ranges to plan");
        List<PlacementRange> ranges = new ArrayList<>();
        for (VersionedEndpoints.ForRange group : placement.reads.endpoints)
        {
            List<Replica> replicas = new ArrayList<>();
            group.get().forEach(replica -> {
                if (replica.isFull())
                    replicas.add(replica(metadata, replica.endpoint()));
            });
            for (long[] range : unwrap(group.range()))
                ranges.add(new PlacementRange(range[0], range[1], replicas));
        }
        ranges.sort(Comparator.comparingLong(r -> r.start));
        return ranges;
    }

    /** The range as (start, end] longs, split in two when it wraps around the ring. */
    static List<long[]> unwrap(Range<Token> range)
    {
        long left = range.left.getLongValue();
        long right = range.right.isMinimum() ? Long.MAX_VALUE : range.right.getLongValue();
        if (range.left.equals(range.right))
            return List.of(new long[]{ Long.MIN_VALUE, Long.MAX_VALUE });
        if (left < right)
            return List.of(new long[]{ left, right });
        List<long[]> parts = new ArrayList<>(2);
        if (left != Long.MAX_VALUE)
            parts.add(new long[]{ left, Long.MAX_VALUE });
        if (right != Long.MIN_VALUE)
            parts.add(new long[]{ Long.MIN_VALUE, right });
        return parts;
    }

    private static Replica replica(ClusterMetadata metadata, InetAddressAndPort endpoint)
    {
        NodeId id = metadata.directory.peerId(endpoint);
        NodeAddresses addresses = id == null ? null : metadata.directory.getNodeAddresses(id);
        Location location = id == null ? null : metadata.directory.location(id);
        InetAddress host = addresses == null ? endpoint.getAddress() : addresses.nativeAddress.getAddress();
        return new Replica(address(host, DatabaseDescriptor.getFlightSqlPort()), location == null ? null : location.datacenter);
    }

    /**
     * The Flight SQL address of a node: its native address and this node's flight_sql_port.  Nodes do not
     * publish their own Flight SQL port, so every node is taken to use the same one.
     */
    public static String address(InetAddress host, int port)
    {
        String text = host.getHostAddress();
        return host instanceof Inet6Address ? '[' + text + "]:" + port : text + ':' + port;
    }

    /** The plan of the table, from the given metadata snapshot. */
    public static List<BulkReadSplitPlanner.Split> plan(ClusterMetadata metadata, KeyspaceMetadata keyspace, TableMetadata table,
                                                       Long targetSplitBytes, String datacenter)
    {
        PlacementHistory.instance();
        List<PlacementRange> ranges = placement(metadata, keyspace);
        long[] estimate = ringEstimate(table, ranges);
        return BulkReadSplitPlanner.plan(ranges, estimate[0], estimate[1], targetSplitBytes, datacenter, DatabaseDescriptor.getConcurrentBulkReads());
    }

    /**
     * Estimated bytes and rows of one copy of the table: the data this node holds (sstables and memtables),
     * divided by the share of the ring it holds a replica of.  Zero when the node holds no replica.
     */
    static long[] ringEstimate(TableMetadata table, List<PlacementRange> ranges)
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(table.id);
        if (cfs == null)
            return new long[]{ 0, 0 };
        String self = address(FBUtilities.getJustBroadcastNativeAddress(), DatabaseDescriptor.getFlightSqlPort());
        double owned = 0;
        for (PlacementRange range : ranges)
            for (Replica replica : range.replicas)
                if (replica.address.equals(self))
                    owned += ((double) range.end - (double) range.start) / RING;
        if (owned <= 0)
            return new long[]{ 0, 0 };

        long bytes = 0;
        long rows = 0;
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            bytes += sstable.uncompressedLength();
            rows += Math.max(0, sstable.getTotalRows());
        }
        for (Memtable memtable : cfs.getTracker().getView().getAllMemtables())
        {
            bytes += memtable.getLiveDataSize();
            rows += memtable.operationCount();
        }
        return new long[]{ (long) (bytes / owned), (long) (rows / owned) };
    }

    /**
     * Whether the replicas of (start, end] are different now from those at the plan's epoch.  Schema changes
     * and movements of other ranges do not count.  The node first catches up to the plan's epoch when it is
     * behind.  When it has no record of that epoch, it counts any change of an overlapping placement range
     * after the epoch, which can say stale when the replicas came back to what they were.
     */
    public static boolean replicasChanged(KeyspaceMetadata keyspace, long start, long end, long planEpoch)
    {
        PlacementHistory history = PlacementHistory.instance();
        ClusterMetadata metadata = ClusterMetadata.current();
        if (metadata.epoch.getEpoch() < planEpoch)
            metadata = ClusterMetadataService.instance().fetchLogFromCMS(Epoch.create(planEpoch));
        DataPlacement now = metadata.placement(keyspace.params.replication);
        if (now == null)
            return true;
        DataPlacements then = history.at(planEpoch);
        if (then != null)
        {
            DataPlacement before = then.get(keyspace.params.replication);
            return before == null || differ(replicaSets(before, start, end), replicaSets(now, start, end), start, end);
        }
        for (VersionedEndpoints.ForRange group : now.reads.endpoints)
        {
            if (group.lastModified().getEpoch() <= planEpoch)
                continue;
            for (long[] range : unwrap(group.range()))
                if (range[0] < end && start < range[1])
                    return true;
        }
        return false;
    }

    /** The pieces of the read placement that overlap (start, end], in token order, with their full replicas. */
    private static List<Object[]> replicaSets(DataPlacement placement, long start, long end)
    {
        List<Object[]> pieces = new ArrayList<>();
        for (VersionedEndpoints.ForRange group : placement.reads.endpoints)
        {
            java.util.Set<InetAddressAndPort> replicas = null;
            for (long[] range : unwrap(group.range()))
            {
                if (range[1] <= start || end <= range[0])
                    continue;
                if (replicas == null)
                {
                    java.util.Set<InetAddressAndPort> full = new java.util.HashSet<>();
                    group.get().forEach(r -> {
                        if (r.isFull())
                            full.add(r.endpoint());
                    });
                    replicas = full;
                }
                pieces.add(new Object[]{ range[0], range[1], replicas });
            }
        }
        pieces.sort(Comparator.comparingLong(p -> (Long) p[0]));
        return pieces;
    }

    /** Whether some token of (start, end] has different replicas in the two placements. */
    private static boolean differ(List<Object[]> a, List<Object[]> b, long start, long end)
    {
        for (Object[] x : a)
        {
            long xs = Math.max((Long) x[0], start);
            long xe = Math.min((Long) x[1], end);
            if (xs >= xe)
                continue;
            long covered = xs;
            for (Object[] y : b)
            {
                long ys = Math.max((Long) y[0], xs);
                long ye = Math.min((Long) y[1], xe);
                if (ys >= ye)
                    continue;
                if (ys != covered || !x[2].equals(y[2]))
                    return true;
                covered = ye;
            }
            if (covered != xe)
                return true;
        }
        return false;
    }
}
