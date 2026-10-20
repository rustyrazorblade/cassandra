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
package org.apache.cassandra.test.microbench;

import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.selection.arena.ArenaScratchPool;

/**
 * Measures the per-query cost of the ArenaScratchPool admission gate on the UNCONTENDED fast path:
 * one lease followed by one close.  The gate runs once per query, not per row, so this is the
 * relevant unit of overhead for the admission backpressure and aging.
 *
 * <p>The single-threaded run isolates the added fast-path work (a monotonic-clock read, an empty
 * waiter-list scan, and a signalAll on an empty condition queue).  The multi-threaded run shows the
 * gate under real lock contention with no capacity pressure (every lease still fits).
 *
 * <p>No wired ant target on this branch.  Run manually with the compiled test classpath:
 * {@code java -cp <cp> org.openjdk.jmh.Main ArenaScratchPoolGateBench}
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2)
@State(Scope.Benchmark)
public class ArenaScratchPoolGateBench
{
    private ArenaScratchPool pool;
    private long leaseBytes;

    @Setup
    public void setup()
    {
        DatabaseDescriptor.daemonInitialization();
        // A large pool so leases always fit: this measures gate overhead, not capacity waits.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(1024L * 1024 * 1024);
        pool = ArenaScratchPool.getInstance();
        leaseBytes = 1024 * 1024; // one block
    }

    /** Uncontended lease + close: the fast path a single query walks. */
    @Benchmark
    @Threads(1)
    public long leaseCloseUncontended() throws Exception
    {
        ArenaScratchPool.QueryScratch scratch = pool.acquire(leaseBytes);
        long cap = scratch.space().capacity();
        scratch.close();
        return cap;
    }

    /** Lease + close under lock contention, but with capacity always available. */
    @Benchmark
    @Threads(8)
    public long leaseCloseContended() throws Exception
    {
        ArenaScratchPool.QueryScratch scratch = pool.acquire(leaseBytes);
        long cap = scratch.space().capacity();
        scratch.close();
        return cap;
    }
}
