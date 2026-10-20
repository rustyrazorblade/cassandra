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
package org.apache.cassandra.distributed.test.flight;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.flight.BulkReadSplits;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * system_views.bulk_read_splits on a cluster: the plan covers the ring with no gap or overlap and gives
 * each split the replicas of its range; a range movement makes only the splits of the moved ranges
 * stale; a schema change makes none stale.  The test calls no nodetool.
 */
public class BulkReadSplitsTest extends TestBaseImpl
{
    private static final class Split
    {
        final long start;
        final long end;
        final Set<String> replicas;
        final long epoch;

        Split(long start, long end, Set<String> replicas, long epoch)
        {
            this.start = start;
            this.end = end;
            this.replicas = replicas;
            this.epoch = epoch;
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Split> plan(IInvokableInstance node, String keyspace, String table)
    {
        Object[][] rows = node.executeInternal("SELECT range_start, range_end, replicas, epoch FROM system_views.bulk_read_splits "
                                               + "WHERE keyspace_name = ? AND table_name = ?", keyspace, table);
        List<Split> splits = new ArrayList<>();
        for (Object[] row : rows)
            splits.add(new Split((Long) row[0], (Long) row[1], new HashSet<>((List<String>) row[2]), (Long) row[3]));
        return splits;
    }

    @SuppressWarnings("unchecked")
    private static List<Split> ranges(IInvokableInstance node, String keyspace)
    {
        Object[][] rows = node.executeInternal("SELECT range_start, range_end, replicas, epoch FROM system_views.range_replicas WHERE keyspace_name = ?", keyspace);
        List<Split> ranges = new ArrayList<>();
        for (Object[] row : rows)
            ranges.add(new Split((Long) row[0], (Long) row[1], new HashSet<>((List<String>) row[2]), (Long) row[3]));
        return ranges;
    }

    private static void assertCoversRing(List<Split> splits)
    {
        assertThat(splits).isNotEmpty();
        long expected = Long.MIN_VALUE;
        for (Split split : splits)
        {
            assertThat(split.start).isEqualTo(expected);
            assertThat(split.end).isGreaterThan(split.start);
            assertThat(split.epoch).isEqualTo(splits.get(0).epoch);
            expected = split.end;
        }
        assertThat(expected).isEqualTo(Long.MAX_VALUE);
    }

    /** The replicas of every placement range that overlaps the split. */
    private static Set<Set<String>> replicasOver(List<Split> ranges, Split split)
    {
        Set<Set<String>> sets = new HashSet<>();
        for (Split range : ranges)
            if (range.start < split.end && split.start < range.end)
                sets.add(range.replicas);
        return sets;
    }

    private static boolean stale(IInvokableInstance node, String keyspace, Split split)
    {
        long start = split.start;
        long end = split.end;
        long epoch = split.epoch;
        return node.callOnInstance(() -> BulkReadSplits.replicasChanged(Schema.instance.getKeyspaceMetadata(keyspace), start, end, epoch));
    }

    @Test
    public void planCoversTheRingWithTheReplicasOfEachRange() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withTokenCount(4)
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3, 4))
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                           .withConfig(c -> c.with(NETWORK, GOSSIP).set("num_tokens", 4))
                                           .start()))
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, v text)");
            for (int i = 0; i < 5000; i++)
                cluster.coordinator(1).execute("INSERT INTO ks.t (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, i, "value " + i);
            cluster.forEach(node -> node.flush("ks"));

            for (IInvokableInstance node : cluster)
            {
                List<Split> ranges = ranges(node, "ks");
                assertCoversRing(ranges);
                assertThat(ranges).allSatisfy(r -> assertThat(r.replicas).hasSize(2));

                for (Long target : new Long[]{ null, 4096L, 1L << 40 })
                {
                    List<Split> splits = target == null ? plan(node, "ks", "t")
                                                        : planWithTarget(node, target);
                    assertCoversRing(splits);
                    for (Split split : splits)
                    {
                        Set<Set<String>> over = replicasOver(ranges, split);
                        assertThat(over).as("split (%d, %d] crosses ranges with different replicas", split.start, split.end).hasSize(1);
                        assertThat(split.replicas).isEqualTo(over.iterator().next());
                    }
                }
                assertThat(planWithTarget(node, 4096L).size()).isGreaterThan(ranges.size());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Split> planWithTarget(IInvokableInstance node, long target)
    {
        Object[][] rows = node.executeInternal("SELECT range_start, range_end, replicas, epoch FROM system_views.bulk_read_splits "
                                               + "WHERE keyspace_name = 'ks' AND table_name = 't' AND target_split_bytes = ?", target);
        List<Split> splits = new ArrayList<>();
        for (Object[] row : rows)
            splits.add(new Split((Long) row[0], (Long) row[1], new HashSet<>((List<String>) row[2]), (Long) row[3]));
        return splits;
    }

    @Test
    public void rangeMovementMakesOnlyTheMovedSplitsStale() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withoutVNodes()
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                                           .withConfig(c -> c.with(NETWORK, GOSSIP))
                                           .start()))
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks.t (k int PRIMARY KEY, v text)");
            // Every node plans once, which also starts its record of placements by epoch.
            for (IInvokableInstance node : cluster)
                assertCoversRing(plan(node, "ks", "t"));
            List<Split> before = plan(cluster.get(1), "ks", "t");
            assertThat(before).noneMatch(s -> stale(cluster.get(1), "ks", s));

            // Schema changes move the epoch on but change no replicas.
            cluster.schemaChange("ALTER TABLE ks.t ADD w int");
            cluster.schemaChange("CREATE TABLE ks.other (k int PRIMARY KEY)");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            for (IInvokableInstance node : cluster)
                assertThat(before).as("after a schema change").noneMatch(s -> stale(node, "ks", s));

            // Move node 2 halfway towards node 3: only the ranges between them change replicas.
            long token2 = cluster.get(2).callOnInstance(() -> Long.valueOf(StorageService.instance.getTokens().get(0)));
            long token3 = cluster.get(3).callOnInstance(() -> Long.valueOf(StorageService.instance.getTokens().get(0)));
            long moveTo = token2 + (token3 - token2) / 2;
            cluster.get(2).runOnInstance(() -> StorageService.instance.move(Long.toString(moveTo)));
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));

            List<Split> after = ranges(cluster.get(1), "ks");
            assertCoversRing(after);
            int staleCount = 0;
            for (Split split : before)
            {
                Set<Set<String>> now = replicasOver(after, split);
                boolean changed = !(now.size() == 1 && now.iterator().next().equals(split.replicas));
                for (IInvokableInstance node : cluster)
                    assertThat(stale(node, "ks", split)).as("split (%d, %d] on node %d", split.start, split.end, node.config().num())
                                                        .isEqualTo(changed);
                if (changed)
                    staleCount++;
            }
            assertThat(staleCount).isPositive().isLessThan(before.size());
        }
    }
}
