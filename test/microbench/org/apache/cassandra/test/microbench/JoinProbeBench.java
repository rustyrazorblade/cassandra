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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Measures the CQL broadcast hash JOIN probe loop (see {@code SelectStatement.joinResults}) for an int
 * (Int32Type) equi-join key.  One JMH matrix gives the honest before/after via {@code keyStrategy}:
 *
 * <ul>
 *   <li>{@code bytebuffer} reproduces the original path exactly: a
 *       {@code HashMap<ByteBuffer, List<List<byte[]>>>} built with {@code ByteBuffer.wrap} and probed
 *       with a fresh {@code ByteBuffer.wrap(...)} per row (allocation + byte-walk content hash).</li>
 *   <li>{@code primitive} uses the fixed-width fast path: {@code QueryOptions.LongJoinHash} keyed on
 *       {@code SelectStatement.packJoinKey(byte[])}, so the probe decodes the key bytes to a long with
 *       no per-row allocation and no byte-walk hash.</li>
 * </ul>
 *
 * <p>Both arms call the SAME production types ({@link QueryOptions.JoinHash},
 * {@link QueryOptions.LongJoinHash}, {@link SelectStatement#packJoinKey(byte[])}) the real join uses,
 * so the bench cannot drift from the shipping code.  The probe loop mirrors {@code joinResults}: per
 * row it does the map {@code get} and sums the matched build-row count, which the {@link Blackhole}
 * consumes so the JIT cannot elide the work.</p>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 4, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 8, time = 2, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2)
@State(Scope.Thread)
public class JoinProbeBench
{
    // Reproducible across runs so before/after are compared on identical data.
    private static final long SEED = 20260919L;

    @Param({ "100000" })
    int buildRows;

    @Param({ "1000000" })
    int rowCount;

    @Param({ "bytebuffer", "primitive" })
    String keyStrategy;

    private boolean primitive;

    // The build side, hashed exactly as resolveJoin does, wrapped in the production JoinHash.
    private QueryOptions.JoinHash joinHash;

    // The probe keys, each the raw serialized int bytes a probe row carries at the join-key index.
    private byte[][] probeKeys;

    @Setup(Level.Trial)
    public void setup()
    {
        primitive = keyStrategy.equals("primitive");

        // Build side: keys 0 .. buildRows-1, one build row each (a single-column row holding the key).
        Map<ByteBuffer, List<List<byte[]>>> byteMap = primitive ? null : new HashMap<>();
        QueryOptions.LongJoinHash longMap = primitive ? new QueryOptions.LongJoinHash(buildRows) : null;
        for (int i = 0; i < buildRows; i++)
        {
            byte[] keyBytes = serializeInt(i);
            List<byte[]> buildRow = Collections.singletonList(keyBytes);
            if (primitive)
                longMap.getOrCreate(SelectStatement.packJoinKey(keyBytes)).add(buildRow);
            else
                byteMap.computeIfAbsent(ByteBuffer.wrap(keyBytes), k -> new ArrayList<>()).add(buildRow);
        }
        joinHash = primitive ? new QueryOptions.JoinHash(longMap) : new QueryOptions.JoinHash(byteMap);

        // Probe side: ~50% of probe keys fall inside [0, buildRows) (a hit); the rest fall inside
        // [buildRows, 2*buildRows) (a miss).  Shuffled implicitly by the RNG draw.
        Random rnd = new Random(SEED);
        probeKeys = new byte[rowCount][];
        for (int i = 0; i < rowCount; i++)
        {
            int key = rnd.nextBoolean() ? rnd.nextInt(buildRows)
                                        : buildRows + rnd.nextInt(buildRows);
            probeKeys[i] = serializeInt(key);
        }
    }

    private static byte[] serializeInt(int value)
    {
        return ByteBufferUtil.getArray(Int32Type.instance.decompose(value));
    }

    @Benchmark
    public void probe(Blackhole bh)
    {
        long matched = 0;
        if (primitive)
        {
            for (byte[] probeKey : probeKeys)
            {
                List<List<byte[]>> matches = joinHash.get(SelectStatement.packJoinKey(probeKey));
                if (matches != null)
                    matched += matches.size();
            }
        }
        else
        {
            for (byte[] probeKey : probeKeys)
            {
                List<List<byte[]>> matches = joinHash.get(ByteBuffer.wrap(probeKey));
                if (matches != null)
                    matched += matches.size();
            }
        }
        bh.consume(matched);
    }
}
