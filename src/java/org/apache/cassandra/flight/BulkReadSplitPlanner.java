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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Cuts the token ring into the splits of {@code system_views.bulk_read_splits}.  The input is the read
 * placement of the table's keyspace, one entry per token range with its replicas, and the estimated size
 * of one copy of the table.  A split never crosses two ranges with different replicas, so every split has
 * one replica list; each range is cut into equal pieces of about the target split size.  When that gives
 * more than {@link #MAX_SPLITS} splits, the pieces grow until it does not.
 *
 * <p>The target is {@code target_split_bytes} when the request gives it.  Otherwise the plan aims at
 * {@value #SPLITS_PER_SLOT} splits for each bulk read slot of the cluster, so every slot has work and a
 * slow split does not hold up the read: the table's size over (replicas in the plan x
 * {@code concurrent_bulk_reads} x {@value #SPLITS_PER_SLOT}), at least {@link #MIN_DEFAULT_SPLIT_BYTES}
 * so a small table is not cut into tiny reads, and at most {@link #MAX_DEFAULT_SPLIT_BYTES}.
 *
 * <p>Tokens are Murmur3 longs.  A range is (start, end]; the ring is (Long.MIN_VALUE, Long.MAX_VALUE].
 */
public final class BulkReadSplitPlanner
{
    /** The smallest and largest split size of a plan with no {@code target_split_bytes}. */
    public static final long MIN_DEFAULT_SPLIT_BYTES = 4L << 20;
    public static final long MAX_DEFAULT_SPLIT_BYTES = 1L << 30;
    /** Splits per bulk read slot that a plan with no {@code target_split_bytes} aims at. */
    public static final int SPLITS_PER_SLOT = 3;
    public static final int MAX_SPLITS = 100_000;

    private static final BigInteger RING = BigInteger.ONE.shiftLeft(64);

    /** A replica: its Flight SQL address and its datacenter. */
    public static final class Replica
    {
        public final String address;
        public final String datacenter;

        public Replica(String address, String datacenter)
        {
            this.address = address;
            this.datacenter = datacenter;
        }

        @Override
        public boolean equals(Object o)
        {
            return o instanceof Replica && ((Replica) o).address.equals(address) && Objects.equals(((Replica) o).datacenter, datacenter);
        }

        @Override
        public int hashCode()
        {
            return address.hashCode();
        }

        @Override
        public String toString()
        {
            return address + '@' + datacenter;
        }
    }

    /** One token range of the read placement, (start, end], with its replicas. */
    public static final class PlacementRange
    {
        public final long start;
        public final long end;
        public final List<Replica> replicas;

        public PlacementRange(long start, long end, List<Replica> replicas)
        {
            if (start >= end)
                throw new IllegalArgumentException("Empty or wrapping range (" + start + ", " + end + ']');
            this.start = start;
            this.end = end;
            this.replicas = replicas;
        }

        BigInteger width()
        {
            return BigInteger.valueOf(end).subtract(BigInteger.valueOf(start));
        }
    }

    /** One split of the plan. */
    public static final class Split
    {
        public final int id;
        public final long start;
        public final long end;
        public final List<String> replicas;
        public final long estimatedBytes;
        public final long estimatedRows;

        Split(int id, long start, long end, List<String> replicas, long estimatedBytes, long estimatedRows)
        {
            this.id = id;
            this.start = start;
            this.end = end;
            this.replicas = replicas;
            this.estimatedBytes = estimatedBytes;
            this.estimatedRows = estimatedRows;
        }
    }

    private BulkReadSplitPlanner()
    {
    }

    /**
     * @param ranges           the read placement: sorted, not overlapping, together the whole ring
     * @param ringBytes        estimated bytes of one copy of the table
     * @param ringRows         estimated rows of one copy of the table
     * @param targetSplitBytes the wanted split size; null for the default (see the class javadoc)
     * @param datacenter       keep only the replicas of this datacenter, or null for all
     * @param slotsPerNode     the bulk read slots of a node ({@code concurrent_bulk_reads}), for the default
     */
    public static List<Split> plan(List<PlacementRange> ranges, long ringBytes, long ringRows, Long targetSplitBytes, String datacenter, int slotsPerNode)
    {
        checkCoversRing(ranges);
        List<PlacementRange> merged = mergeSameReplicas(ranges);
        if (merged.size() > MAX_SPLITS)
            throw BulkReadException.unsupported("The ring has " + merged.size() + " ranges with different replicas, more than "
                                                + MAX_SPLITS + " splits");

        long target = targetSplitBytes == null ? defaultTarget(merged, ringBytes, datacenter, slotsPerNode) : Math.max(1, targetSplitBytes);
        double[] bytes = new double[merged.size()];
        double[] rows = new double[merged.size()];
        for (int i = 0; i < merged.size(); i++)
        {
            double fraction = merged.get(i).width().doubleValue() / RING.doubleValue();
            bytes[i] = Math.max(0, ringBytes) * fraction;
            rows[i] = Math.max(0, ringRows) * fraction;
        }

        long[] pieces = pieces(merged, bytes, target);
        long total = sum(pieces);
        while (total > MAX_SPLITS)
        {
            // Grow the split size in proportion and cut again; each range keeps at least one piece.
            target = (long) Math.min(Long.MAX_VALUE / 2.0, Math.ceil(target * ((double) total / MAX_SPLITS)) + 1);
            pieces = pieces(merged, bytes, target);
            total = sum(pieces);
        }

        List<Split> splits = new ArrayList<>((int) total);
        for (int i = 0; i < merged.size(); i++)
        {
            PlacementRange range = merged.get(i);
            BigInteger width = range.width();
            long k = pieces[i];
            long start = range.start;
            List<String> addresses = new ArrayList<>();
            for (Replica r : range.replicas)
                if (datacenter == null || datacenter.equals(r.datacenter))
                    addresses.add(r.address);
            for (long j = 1; j <= k; j++)
            {
                long end = j == k ? range.end
                                  : BigInteger.valueOf(range.start).add(width.multiply(BigInteger.valueOf(j)).divide(BigInteger.valueOf(k))).longValue();
                int id = splits.size();
                splits.add(new Split(id, start, end, rotate(addresses, id), Math.round(bytes[i] / k), Math.round(rows[i] / k)));
                start = end;
            }
        }
        return splits;
    }

    /** The split size of a plan with no target: {@value #SPLITS_PER_SLOT} splits per slot of the replicas in the plan. */
    private static long defaultTarget(List<PlacementRange> ranges, long ringBytes, String datacenter, int slotsPerNode)
    {
        Set<String> nodes = new HashSet<>();
        for (PlacementRange range : ranges)
            for (Replica replica : range.replicas)
                if (datacenter == null || datacenter.equals(replica.datacenter))
                    nodes.add(replica.address);
        long wanted = (long) Math.max(1, nodes.size()) * Math.max(1, slotsPerNode) * SPLITS_PER_SLOT;
        // rounded up, so the table is cut into at most the wanted number of splits
        long target = Math.max(0, ringBytes) / wanted + (Math.max(0, ringBytes) % wanted == 0 ? 0 : 1);
        return Math.max(MIN_DEFAULT_SPLIT_BYTES, Math.min(MAX_DEFAULT_SPLIT_BYTES, target));
    }

    /** The replicas starting at a different one for each split, so the preferred replica changes from split to split. */
    private static List<String> rotate(List<String> addresses, int id)
    {
        if (addresses.size() < 2)
            return addresses;
        List<String> rotated = new ArrayList<>(addresses);
        Collections.rotate(rotated, -(id % addresses.size()));
        return rotated;
    }

    private static long[] pieces(List<PlacementRange> ranges, double[] bytes, long target)
    {
        long[] pieces = new long[ranges.size()];
        for (int i = 0; i < pieces.length; i++)
        {
            long wanted = (long) Math.max(1, Math.ceil(bytes[i] / target));
            pieces[i] = ranges.get(i).width().min(BigInteger.valueOf(wanted)).longValue();
        }
        return pieces;
    }

    private static long sum(long[] values)
    {
        long sum = 0;
        for (long v : values)
            sum += v;
        return sum;
    }

    private static List<PlacementRange> mergeSameReplicas(List<PlacementRange> ranges)
    {
        List<PlacementRange> merged = new ArrayList<>(ranges.size());
        for (PlacementRange range : ranges)
        {
            PlacementRange last = merged.isEmpty() ? null : merged.get(merged.size() - 1);
            if (last != null && last.end == range.start && new HashSet<>(last.replicas).equals(new HashSet<>(range.replicas)))
                merged.set(merged.size() - 1, new PlacementRange(last.start, range.end, last.replicas));
            else
                merged.add(range);
        }
        return merged;
    }

    private static void checkCoversRing(List<PlacementRange> ranges)
    {
        if (ranges.isEmpty())
            throw BulkReadException.unsupported("The keyspace has no token ranges to plan");
        long expected = Long.MIN_VALUE;
        for (PlacementRange range : ranges)
        {
            if (range.start != expected)
                throw new IllegalStateException("The placement does not cover the ring: a range starts at " + range.start + ", expected " + expected);
            expected = range.end;
        }
        if (expected != Long.MAX_VALUE)
            throw new IllegalStateException("The placement does not cover the ring: it ends at " + expected);
    }
}
