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

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.BitSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Follow-up (task #18) before/after: the block-zeroing on lease release, inside the pool lock versus
 * off it.  This isolates the ONE variable the change touches: whether the full-block memset runs
 * while the shared pool {@link ReentrantLock} is held.
 *
 * <ul>
 *   <li>BEFORE ({@link #releaseZeroUnderLock}) models the old close(): the lock is held while the
 *       block is zeroed, so every release serializes behind a 256 KiB memset.</li>
 *   <li>AFTER ({@link #releaseZeroOffLock}) models the new close(): the block is zeroed BEFORE its
 *       free bit is set, off the lock, so the locked section is only the bit-set.  The block stays
 *       privately owned until its bit is published, so a reuse never sees a prior tenant's bytes.</li>
 * </ul>
 *
 * <p>Each op leases one free block, touches it, and releases it.  The pool holds far more blocks than
 * threads, so a lease never waits on admission; the contention measured is purely the release path.
 * Both variants zero the same 256 KiB per op, so the total memset work is equal; only the lock hold
 * time differs.  The win, if any, appears as throughput that scales with threads instead of
 * flattening on the serialized memset.
 *
 * <p>Run with several thread counts to see the contention effect (no wired ant target on this branch):
 * {@code java -cp <cp> org.openjdk.jmh.Main ArenaReleaseContentionBench -t 1}
 * {@code java -cp <cp> org.openjdk.jmh.Main ArenaReleaseContentionBench -t 4}
 * {@code java -cp <cp> org.openjdk.jmh.Main ArenaReleaseContentionBench -t 8}
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2)
@State(Scope.Benchmark)
public class ArenaReleaseContentionBench
{
    private static final int BLOCK_SIZE = 256 * 1024; // matches ArenaScratchPool.BLOCK_SIZE
    // Far more blocks than any plausible thread count, so a lease never waits on admission.
    private static final int BLOCK_COUNT = 256;

    @Param({ "underLock", "offLock" })
    String variant;

    private Arena arena;
    private MemorySegment backing;
    private BitSet freeBlocks;
    private ReentrantLock lock;

    @Setup
    public void setup()
    {
        arena = Arena.ofShared();
        backing = arena.allocate((long) BLOCK_COUNT * BLOCK_SIZE);
        freeBlocks = new BitSet(BLOCK_COUNT);
        freeBlocks.set(0, BLOCK_COUNT);
        lock = new ReentrantLock();
    }

    @TearDown
    public void tearDown()
    {
        arena.close();
    }

    /** Lease one free block.  Mirrors ArenaScratchPool.takeBlocks for a single-block run. */
    private int acquireOne()
    {
        lock.lock();
        try
        {
            int b = freeBlocks.nextSetBit(0);
            freeBlocks.clear(b);
            return b;
        }
        finally
        {
            lock.unlock();
        }
    }

    @Benchmark
    public void leaseAndRelease(Blackhole bh)
    {
        int block = acquireOne();
        long off = (long) block * BLOCK_SIZE;

        // Touch the block so it is a real tenant, then release it by the variant under test.
        backing.asSlice(off, BLOCK_SIZE).fill((byte) 0xAB);
        bh.consume(block);

        if (variant.equals("underLock"))
            releaseZeroUnderLock(block, off);
        else
            releaseZeroOffLock(block, off);
    }

    /** BEFORE: zero the block while holding the lock. */
    private void releaseZeroUnderLock(int block, long off)
    {
        lock.lock();
        try
        {
            backing.asSlice(off, BLOCK_SIZE).fill((byte) 0);
            freeBlocks.set(block);
        }
        finally
        {
            lock.unlock();
        }
    }

    /** AFTER: zero the block off the lock, then publish its free bit under the lock. */
    private void releaseZeroOffLock(int block, long off)
    {
        backing.asSlice(off, BLOCK_SIZE).fill((byte) 0);
        lock.lock();
        try
        {
            freeBlocks.set(block);
        }
        finally
        {
            lock.unlock();
        }
    }
}
