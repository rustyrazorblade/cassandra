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
package org.apache.cassandra.metrics;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.Meter;

import org.apache.cassandra.cql3.selection.arena.ArenaScratchPool;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Metrics for the CQL CEP guardrails: the arena aggregation scratch pool and the per-query limits.
 *
 * <p>The gauges read LIVE pool state so an operator sees committed-scratch pressure against the ceiling
 * before a query is rejected.  The meters count rejections per limit, and every rejection also marks a
 * roll-up meter, so a burst of any kind is visible as one number.
 *
 * <p>Each meter is marked from the cold path immediately before its throw, so the counting adds no cost
 * on the hot path.  Use the helper per limit (e.g. {@link #arenaRowCapRejected()}), which marks both the
 * specific meter and {@link #totalRejected}, mirroring {@link DenylistMetrics}.
 */
public class CepGuardrailMetrics
{
    public static final String TYPE_NAME = "CepGuardrails";

    /** Constructed once; reference it from a throw site to mark a rejection. */
    public static final CepGuardrailMetrics instance = new CepGuardrailMetrics();

    /** Live committed scratch bytes across the arena pool. */
    public final Gauge<Long> liveScratchBytes;
    /** The committed-scratch ceiling (the RAM budget the pool admits against). */
    public final Gauge<Long> scratchCeilingBytes;
    /** High-water of committed scratch bytes since start. */
    public final Gauge<Long> scratchHighWaterBytes;
    /** Sum of the per-query reservations of all currently admitted queries. */
    public final Gauge<Long> scratchReservedBytes;

    /** Rejections from the arena row cap (max_rows / window full). */
    public final Meter arenaRowCapRejected;
    /** Rejections from the per-query arena byte cap (max_query_bytes / row-too-large). */
    public final Meter arenaQueryBytesRejected;
    /** Rejections from the committed ceiling (reservation over ceiling / admission timeout). */
    public final Meter arenaCeilingRejected;
    /** Rejections from the join row cap (cql.join.max_rows). */
    public final Meter joinMaxRowsRejected;
    /** Rejections from the expression nesting-depth limit. */
    public final Meter expressionDepthRejected;
    /** Rejections from the per-query transform timeout. */
    public final Meter transformTimeoutRejected;
    /** Every rejection above also marks this roll-up meter. */
    public final Meter totalRejected;

    public CepGuardrailMetrics()
    {
        MetricNameFactory factory = new DefaultNameFactory(TYPE_NAME, "CepGuardrails");

        // Gauges read the live pool.  Reading isInitialized() first avoids forcing pool construction as a
        // side effect of a metrics scrape; a pool that does not exist yet reports 0.
        liveScratchBytes = Metrics.register(factory.createMetricName("LiveScratchBytes"),
                                            () -> poolStat(PoolField.COMMITTED));
        scratchCeilingBytes = Metrics.register(factory.createMetricName("ScratchCeilingBytes"),
                                               () -> poolStat(PoolField.CEILING));
        scratchHighWaterBytes = Metrics.register(factory.createMetricName("ScratchHighWaterBytes"),
                                                 () -> poolStat(PoolField.HIGH_WATER));
        scratchReservedBytes = Metrics.register(factory.createMetricName("ScratchReservedBytes"),
                                                () -> poolStat(PoolField.RESERVED));

        arenaRowCapRejected = Metrics.meter(factory.createMetricName("ArenaRowCapRejected"));
        arenaQueryBytesRejected = Metrics.meter(factory.createMetricName("ArenaQueryBytesRejected"));
        arenaCeilingRejected = Metrics.meter(factory.createMetricName("ArenaCeilingRejected"));
        joinMaxRowsRejected = Metrics.meter(factory.createMetricName("JoinMaxRowsRejected"));
        expressionDepthRejected = Metrics.meter(factory.createMetricName("ExpressionDepthRejected"));
        transformTimeoutRejected = Metrics.meter(factory.createMetricName("TransformTimeoutRejected"));
        totalRejected = Metrics.meter(factory.createMetricName("TotalRejected"));
    }

    private enum PoolField { COMMITTED, CEILING, HIGH_WATER, RESERVED }

    private static long poolStat(PoolField field)
    {
        if (!ArenaScratchPool.isInitialized())
            return 0L;
        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();
        switch (field)
        {
            case COMMITTED:  return stats.committedBytes;
            case CEILING:    return stats.committedCeiling;
            // PoolStats carries the committed-bytes high-water in leasedBytesHighWater (built from
            // committedHighWater.get() in getStats()).
            case HIGH_WATER: return stats.leasedBytesHighWater;
            case RESERVED:   return stats.reservedBytes;
            default:         return 0L;
        }
    }

    public void arenaRowCapRejected()
    {
        arenaRowCapRejected.mark();
        totalRejected.mark();
    }

    public void arenaQueryBytesRejected()
    {
        arenaQueryBytesRejected.mark();
        totalRejected.mark();
    }

    public void arenaCeilingRejected()
    {
        arenaCeilingRejected.mark();
        totalRejected.mark();
    }

    public void joinMaxRowsRejected()
    {
        joinMaxRowsRejected.mark();
        totalRejected.mark();
    }

    public void expressionDepthRejected()
    {
        expressionDepthRejected.mark();
        totalRejected.mark();
    }

    public void transformTimeoutRejected()
    {
        transformTimeoutRejected.mark();
        totalRejected.mark();
    }
}
