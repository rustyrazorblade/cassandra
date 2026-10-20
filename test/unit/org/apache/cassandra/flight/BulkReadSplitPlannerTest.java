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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.flight.BulkReadSplitPlanner.PlacementRange;
import org.apache.cassandra.flight.BulkReadSplitPlanner.Replica;
import org.apache.cassandra.flight.BulkReadSplitPlanner.Split;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class BulkReadSplitPlannerTest
{
    private static final long GIB = 1L << 30;
    private static final long MIB = 1L << 20;
    /** concurrent_bulk_reads of the planning node. */
    private static final int SLOTS = 4;

    /** A ring of {@code nodes} nodes with {@code tokensPerNode} random tokens each, {@code rf} replicas per range over two DCs. */
    static List<PlacementRange> ring(Random random, int nodes, int tokensPerNode, int rf)
    {
        int count = nodes * tokensPerNode;
        long[] tokens = random.longs(count).sorted().distinct().toArray();
        int[] owner = new int[tokens.length];
        for (int i = 0; i < owner.length; i++)
            owner[i] = random.nextInt(nodes);
        List<PlacementRange> ranges = new ArrayList<>();
        long start = Long.MIN_VALUE;
        for (int i = 0; i <= tokens.length; i++)
        {
            long end = i == tokens.length ? Long.MAX_VALUE : tokens[i];
            if (end == start)
                continue;
            List<Replica> replicas = new ArrayList<>();
            int first = owner[i % owner.length];
            for (int r = 0; r < rf; r++)
            {
                int node = (first + r) % nodes;
                replicas.add(new Replica("10.0." + (node / 250) + '.' + (node % 250) + ":9044", node % 2 == 0 ? "dc1" : "dc2"));
            }
            ranges.add(new PlacementRange(start, end, replicas));
            start = end;
        }
        return ranges;
    }

    /** The splits cover the ring with no gap or overlap, in token order, ids in order, and each lies in one range with its replicas. */
    static void assertValid(List<Split> splits, List<PlacementRange> ranges, String datacenter)
    {
        assertThat(splits).isNotEmpty().hasSizeLessThanOrEqualTo(BulkReadSplitPlanner.MAX_SPLITS);
        long expected = Long.MIN_VALUE;
        int range = 0;
        for (int i = 0; i < splits.size(); i++)
        {
            Split split = splits.get(i);
            assertThat(split.id).isEqualTo(i);
            assertThat(split.start).isEqualTo(expected);
            assertThat(split.end).isGreaterThan(split.start);
            while (ranges.get(range).end < split.end)
                range++;
            PlacementRange owner = ranges.get(range);
            // The split ends inside one range; every range it spans must have the same replicas.
            for (int r = range; r >= 0 && ranges.get(r).end > split.start; r--)
                assertThat(new java.util.HashSet<>(ranges.get(r).replicas)).isEqualTo(new java.util.HashSet<>(owner.replicas));
            List<String> wanted = new ArrayList<>();
            for (Replica replica : owner.replicas)
                if (datacenter == null || datacenter.equals(replica.datacenter))
                    wanted.add(replica.address);
            assertThat(split.replicas).containsExactlyInAnyOrderElementsOf(wanted);
            expected = split.end;
        }
        assertThat(expected).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    public void wholeRingOneReplica()
    {
        List<PlacementRange> ring = List.of(new PlacementRange(Long.MIN_VALUE, Long.MAX_VALUE, List.of(new Replica("127.0.0.1:9044", "dc1"))));
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 10 * GIB, 1000, GIB, null, SLOTS);
        assertThat(splits).hasSize(10);
        assertValid(splits, ring, null);
        assertThat(splits.get(0).estimatedBytes).isEqualTo(GIB);
        assertThat(splits.stream().mapToLong(s -> s.estimatedRows).sum()).isEqualTo(1000);

        assertThat(BulkReadSplitPlanner.plan(ring, 0, 0, null, null, SLOTS)).hasSize(1);
        assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, 5 * GIB, null, SLOTS)).hasSize(2);
    }

    @Test
    public void splitsFollowTheReplicaRanges()
    {
        Random random = new Random(1);
        List<PlacementRange> ring = ring(random, 12, 16, 3);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 500 * GIB, 1_000_000, null, null, SLOTS);
        assertValid(splits, ring, null);
        assertThat(splits.size()).isBetween(500, 500 + ring.size());
    }

    @Test
    public void datacenterKeepsOnlyItsReplicas()
    {
        Random random = new Random(2);
        List<PlacementRange> ring = ring(random, 8, 4, 4);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 3 * GIB, 0, null, "dc2", SLOTS);
        assertValid(splits, ring, "dc2");
        assertThat(splits).allSatisfy(s -> assertThat(s.replicas).allMatch(a -> Integer.parseInt(a.split("[.:]")[3]) % 2 == 1));
        assertThat(BulkReadSplitPlanner.plan(ring, 3 * GIB, 0, null, "nowhere", SLOTS)).allSatisfy(s -> assertThat(s.replicas).isEmpty());
    }

    @Test
    public void preferredReplicaChangesFromSplitToSplit()
    {
        List<Replica> replicas = List.of(new Replica("a:1", "dc1"), new Replica("b:1", "dc1"), new Replica("c:1", "dc1"));
        List<PlacementRange> ring = List.of(new PlacementRange(Long.MIN_VALUE, Long.MAX_VALUE, replicas));
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 6 * GIB, 0, GIB, null, SLOTS);
        assertThat(splits).extracting(s -> s.replicas.get(0)).containsExactly("a:1", "b:1", "c:1", "a:1", "b:1", "c:1");
    }

    @Test
    public void neverMoreThanOneHundredThousandSplits()
    {
        Random random = new Random(3);
        List<PlacementRange> ring = ring(random, 100, 16, 3);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 1L << 60, 1L << 40, 1L, null, SLOTS);
        assertValid(splits, ring, null);
        assertThat(splits.size()).isLessThanOrEqualTo(BulkReadSplitPlanner.MAX_SPLITS).isGreaterThan(BulkReadSplitPlanner.MAX_SPLITS / 2);
    }

    @Test
    public void adjacentRangesWithTheSameReplicasAreMerged()
    {
        List<Replica> a = List.of(new Replica("a:1", "dc1"), new Replica("b:1", "dc1"));
        List<Replica> b = List.of(new Replica("b:1", "dc1"), new Replica("a:1", "dc1"));
        List<Replica> c = List.of(new Replica("c:1", "dc1"));
        List<PlacementRange> ring = List.of(new PlacementRange(Long.MIN_VALUE, -10, a),
                                            new PlacementRange(-10, 10, b),
                                            new PlacementRange(10, Long.MAX_VALUE, c));
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 0, 0, null, null, SLOTS);
        assertThat(splits).hasSize(2);
        assertThat(splits.get(0).end).isEqualTo(10);
    }

    @Test
    public void aTinyRangeIsNeverCutBelowOneToken()
    {
        List<Replica> a = List.of(new Replica("a:1", "dc1"));
        List<Replica> b = List.of(new Replica("b:1", "dc1"));
        List<PlacementRange> ring = List.of(new PlacementRange(Long.MIN_VALUE, 0, a), new PlacementRange(0, 2, b),
                                            new PlacementRange(2, Long.MAX_VALUE, a));
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 1L << 62, 0, 1L << 20, null, SLOTS);
        assertValid(splits, ring, null);
        assertThat(splits.stream().filter(s -> s.start >= 0 && s.end <= 2)).isNotEmpty();
    }

    @Test
    public void aPlacementWithAGapIsAnError()
    {
        List<Replica> a = List.of(new Replica("a:1", "dc1"));
        assertThatThrownBy(() -> BulkReadSplitPlanner.plan(List.of(new PlacementRange(Long.MIN_VALUE, 0, a), new PlacementRange(1, Long.MAX_VALUE, a)),
                                                           0, 0, null, null, SLOTS))
        .isInstanceOf(IllegalStateException.class);
    }

    /** A ring of {@code nodes} nodes with {@code tokensPerNode} ranges each, one replica per range, all ranges of the same width. */
    private static List<PlacementRange> evenRing(int nodes, int tokensPerNode)
    {
        int count = nodes * tokensPerNode;
        List<PlacementRange> ranges = new ArrayList<>();
        BigInteger min = BigInteger.valueOf(Long.MIN_VALUE);
        BigInteger width = BigInteger.valueOf(Long.MAX_VALUE).subtract(min);
        long start = Long.MIN_VALUE;
        for (int i = 1; i <= count; i++)
        {
            long end = i == count ? Long.MAX_VALUE : min.add(width.multiply(BigInteger.valueOf(i)).divide(BigInteger.valueOf(count))).longValue();
            int node = (i - 1) % nodes;
            ranges.add(new PlacementRange(start, end, List.of(new Replica("10.0.0." + node + ":9044", "dc1"))));
            start = end;
        }
        return ranges;
    }

    /** With no target, a table smaller than the 4 MiB floor gets one split per range with its own replicas. */
    @Test
    public void defaultPlanOfATinyTableIsOneSplitPerRange()
    {
        List<PlacementRange> ring = evenRing(3, 4);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 3 * MIB, 3000, null, null, SLOTS);
        assertValid(splits, ring, null);
        assertThat(splits).hasSize(ring.size());
        assertThat(BulkReadSplitPlanner.plan(ring, 0, 0, null, null, SLOTS)).hasSize(ring.size());
    }

    /**
     * With no target, the plan aims at three splits per bulk read slot of the cluster: 112 MB on 3 nodes
     * with 4 slots each wants 36 splits.  The 4 MiB floor rounds each range's pieces up, so the 12 ranges
     * of 9.3 MB take 3 splits each.
     */
    @Test
    public void defaultPlanAimsAtThreeSplitsPerSlot()
    {
        long bytes = 112_070_000L;
        List<PlacementRange> ring = evenRing(3, 4);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, bytes, 1_000_000, null, null, SLOTS);
        assertValid(splits, ring, null);
        assertThat(splits).hasSize(36);

        // 3 replicas of every range (RF 3 on 3 nodes): one range, cut at the 4 MiB floor
        List<Replica> all = List.of(new Replica("a:1", "dc1"), new Replica("b:1", "dc1"), new Replica("c:1", "dc1"));
        List<PlacementRange> replicated = List.of(new PlacementRange(Long.MIN_VALUE, Long.MAX_VALUE, all));
        assertThat(BulkReadSplitPlanner.plan(replicated, bytes, 0, null, null, SLOTS)).hasSize((int) Math.ceil(bytes / (4.0 * MIB)));

        // 10 GiB on the same 3 nodes: 36 splits of about 284 MiB, above the floor
        List<Split> larger = BulkReadSplitPlanner.plan(replicated, 10 * GIB, 0, null, null, SLOTS);
        assertThat(larger).hasSize(36);
        assertThat(larger.get(0).estimatedBytes).isEqualTo(Math.round(10.0 * GIB / 36));

        // the slots of the planning node count: 8 slots want 72 splits
        assertThat(BulkReadSplitPlanner.plan(replicated, 10 * GIB, 0, null, null, 8)).hasSize(72);
    }

    /** The nodes counted are the replicas left after the datacenter filter. */
    @Test
    public void defaultPlanCountsTheNodesOfTheDatacenter()
    {
        List<Replica> replicas = List.of(new Replica("a:1", "dc1"), new Replica("b:1", "dc1"), new Replica("c:1", "dc2"));
        List<PlacementRange> ring = List.of(new PlacementRange(Long.MIN_VALUE, Long.MAX_VALUE, replicas));
        assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, null, null, SLOTS)).hasSize(3 * SLOTS * 3);
        assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, null, "dc1", SLOTS)).hasSize(2 * SLOTS * 3);
        assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, null, "dc2", SLOTS)).hasSize(SLOTS * 3);
        // no replica in the datacenter: planned as one node
        assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, null, "nowhere", SLOTS)).hasSize(SLOTS * 3);
    }

    /** With no target, a split is never larger than 1 GiB: a huge table gets more splits than three per slot. */
    @Test
    public void defaultPlanCapsSplitsAtOneGibibyte()
    {
        List<PlacementRange> ring = evenRing(3, 4);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 50 * 1024 * GIB, 0, null, null, SLOTS);
        assertValid(splits, ring, null);
        // each of the 12 ranges is cut into whole pieces of at most 1 GiB
        assertThat(splits.size()).isBetween(50 * 1024, 50 * 1024 + ring.size());
        assertThat(splits).allSatisfy(s -> assertThat(s.estimatedBytes).isLessThanOrEqualTo(GIB));
    }

    /** The 100,000 split limit still grows the splits of a default plan. */
    @Test
    public void defaultPlanStillHasAtMostOneHundredThousandSplits()
    {
        Random random = new Random(5);
        List<PlacementRange> ring = ring(random, 100, 16, 3);
        List<Split> splits = BulkReadSplitPlanner.plan(ring, 1L << 60, 1L << 40, null, null, SLOTS);
        assertValid(splits, ring, null);
        assertThat(splits.size()).isLessThanOrEqualTo(BulkReadSplitPlanner.MAX_SPLITS).isGreaterThan(BulkReadSplitPlanner.MAX_SPLITS / 2);
    }

    /** An explicit target_split_bytes is used as it is, whatever the cluster's slots. */
    @Test
    public void explicitTargetIgnoresTheSlots()
    {
        List<PlacementRange> ring = List.of(new PlacementRange(Long.MIN_VALUE, Long.MAX_VALUE, List.of(new Replica("127.0.0.1:9044", "dc1"))));
        for (int slots : new int[]{ 1, 4, 64 })
        {
            assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, 5 * GIB, null, slots)).hasSize(2);
            assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, MIB, null, slots)).hasSize(10 * 1024);
            assertThat(BulkReadSplitPlanner.plan(ring, 10 * GIB, 0, 2 * GIB, null, slots)).hasSize(5);
        }
        List<PlacementRange> even = evenRing(3, 4);
        assertThat(BulkReadSplitPlanner.plan(even, 112_070_000L, 0, GIB, null, SLOTS)).hasSize(even.size());
    }

    /**
     * Burn: plan {@link CassandraRelevantProperties#TEST_FLIGHT_BURN_TABLES} tables (100,000 by default) of
     * random sizes from 0 to 50 TiB on a ring of 64 nodes with 16 tokens each, and check every plan.
     */
    @Test
    public void burnManyTables()
    {
        int tables = CassandraRelevantProperties.TEST_FLIGHT_BURN_TABLES.getInt();
        Random random = new Random(4);
        List<PlacementRange> ring = ring(random, 64, 16, 3);
        long started = System.nanoTime();
        long splits = 0;
        for (int t = 0; t < tables; t++)
        {
            long bytes = random.nextInt(10) == 0 ? (long) (random.nextDouble() * 50 * (1L << 40)) : random.nextInt(1 << 30);
            Long target = random.nextInt(5) == 0 ? (long) (1 + random.nextInt(1 << 30)) : null;
            String datacenter = random.nextBoolean() ? null : "dc1";
            List<Split> plan = BulkReadSplitPlanner.plan(ring, bytes, bytes / 100, target, datacenter, SLOTS);
            if (t % 997 == 0)
                assertValid(plan, ring, datacenter);
            else
                assertThat(plan.size()).isBetween(1, BulkReadSplitPlanner.MAX_SPLITS);
            splits += plan.size();
        }
        System.out.println("Planned " + tables + " tables, " + splits + " splits, in " + (System.nanoTime() - started) / 1_000_000 + " ms");
    }

    static BigInteger width(Split s)
    {
        return BigInteger.valueOf(s.end).subtract(BigInteger.valueOf(s.start));
    }
}
