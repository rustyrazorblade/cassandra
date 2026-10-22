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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.memory.BufferPool;

/**
 * Cost of {@link BufferPool#get} and {@link BufferPool#put} for one buffer, and for a batch of buffers
 * that are all held at the same time.  In {@code getPut} the chunk becomes free on every put and goes
 * back to the global pool; the {@code Held} variants keep one buffer out so the chunk stays local.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2, jvmArgsAppend = { "-Dcassandra.debugrefcount=false" })
@State(Scope.Benchmark)
public class BufferPoolBench
{
    /** 64 bytes uses the tiny pool; the other sizes use normal chunks. */
    @Param({ "64", "4096", "16384" })
    int size;

    /** Batch of buffers held at once; 8 x 16KiB fills one normal chunk. */
    @Param({ "8" })
    int batch;

    BufferPool pool;

    @Setup(Level.Trial)
    public void setup()
    {
        pool = new BufferPool("bench", 256L << 20, true);
    }

    @TearDown(Level.Trial)
    public void teardown()
    {
        pool.unsafeReset();
    }

    @State(Scope.Thread)
    public static class Held
    {
        BufferPool pool;
        ByteBuffer[] buffers;
        ByteBuffer pinned;

        @Setup(Level.Trial)
        public void setup(BufferPoolBench bench)
        {
            pool = bench.pool;
            buffers = new ByteBuffer[bench.batch];
            // allocated on the benchmark thread, so it keeps that thread's current chunk in use
            pinned = pool.get(bench.size, BufferType.OFF_HEAP);
        }

        @TearDown(Level.Trial)
        public void teardown()
        {
            pool.put(pinned);
        }
    }

    @Benchmark
    public ByteBuffer getPut()
    {
        ByteBuffer buffer = pool.get(size, BufferType.OFF_HEAP);
        pool.put(buffer);
        return buffer;
    }

    @Benchmark
    public ByteBuffer getPutHeld(Held held)
    {
        ByteBuffer buffer = pool.get(size, BufferType.OFF_HEAP);
        pool.put(buffer);
        return buffer;
    }

    @Benchmark
    public ByteBuffer[] getPutBatchHeld(Held held)
    {
        ByteBuffer[] buffers = held.buffers;
        for (int i = 0; i < buffers.length; i++)
            buffers[i] = pool.get(size, BufferType.OFF_HEAP);
        for (int i = 0; i < buffers.length; i++)
            pool.put(buffers[i]);
        return buffers;
    }
}
