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
package org.apache.cassandra.cql3.selection.arena;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.utils.MonotonicClock;

/**
 * Program-lifetime scratch pool for arena aggregation.
 * Holds ONE shared backing segment and sub-allocates fixed 1 MB blocks via thread-safe lease/release.
 *
 * <p>Each lease reserves a single CONTIGUOUS run of blocks up front, sized to the per-query cap.
 * A contiguous run lets the lease address any offset in its space as {@code base + offset}, which
 * is always valid off-heap memory.  A fragmented run would make {@code base + offset} walk into
 * blocks owned by other leases and corrupt or leak their data, so the pool never hands out a
 * fragmented lease.
 *
 * <p>All leases are the same size, so the pool never fragments: it holds
 * {@code floor(totalBytes / runBytes)} interchangeable slots.  Blocks are zeroed on release, so a
 * lease never observes a prior tenant's bytes.
 *
 * <p>Enforces the atomic invariant: sum(live leased bytes) &lt;= totalBytes.
 *
 * <h2>Admission gate</h2>
 * The pool is bounded by BYTES, not by a thread count.  When no run is free, a caller WAITS on the
 * pool instead of failing immediately or spinning.  A caller that cannot be admitted by its
 * deadline (the query's remaining read timeout) is rejected with {@link OverloadedException} so
 * drivers back off.
 *
 * <h2>Anti-starvation aging</h2>
 * A large query needs a wide contiguous run; a stream of small queries can keep the free space
 * fragmented and starve it forever.  To bound that, each waiting query records the time of its
 * FIRST admission failure.  Small queries may bypass a waiting large query (better throughput) only
 * until the large query's wait passes the aging threshold
 * ({@link DatabaseDescriptor#getAggregationScratchAgingThreshold}).  Past the threshold the pool
 * reserves freed blocks for the oldest aged query and admits no new query until that one runs.  The
 * threshold is an ABSOLUTE duration measured from the first failure, not a fraction of the timeout
 * and not a bypass count.
 */
public final class ArenaScratchPool
{
    private static final Logger logger = LoggerFactory.getLogger(ArenaScratchPool.class);
    private static final int BLOCK_SIZE = 1024 * 1024; // 1 MB blocks

    // Lazy initialization holder idiom (matches JsonbNative)
    private static class Holder
    {
        static final ArenaScratchPool INSTANCE;

        static
        {
            try
            {
                INSTANCE = new ArenaScratchPool();
            }
            catch (Throwable t)
            {
                logger.error("Failed to initialize ArenaScratchPool", t);
                throw new ExceptionInInitializerError(t);
            }
        }
    }

    private final Arena arena;
    private final MemorySegment backingSegment;
    private final long totalBytes;
    private final int blockCount;
    private final BitSet freeBlocks;
    private final ReentrantLock lock;
    private final Condition capacityChanged;
    private final List<Waiter> waiters;
    private long leasedBytes;
    private long leasedBytesHighWater;
    private long overloadRejections;

    private ArenaScratchPool()
    {
        this.arena = Arena.ofShared(); // Never closed
        // The byte budget defaults to a heap-fraction, grounded on native_transport_max_request_data_in_flight
        // (maxMemory()/10).  An explicit cassandra.cql.arena_aggregation.max_bytes overrides it verbatim.
        this.totalBytes = CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.getLong(groundedMaxBytes());
        this.blockCount = (int) ((totalBytes + BLOCK_SIZE - 1) / BLOCK_SIZE);
        this.backingSegment = arena.allocate((long) blockCount * BLOCK_SIZE);
        this.freeBlocks = new BitSet(blockCount);
        this.freeBlocks.set(0, blockCount); // All blocks start free
        this.lock = new ReentrantLock();
        this.capacityChanged = lock.newCondition();
        this.waiters = new ArrayList<>();
        this.leasedBytes = 0;
        this.leasedBytesHighWater = 0;
        this.overloadRejections = 0;

        logger.info("ArenaScratchPool initialized: {} bytes ({} blocks of {} bytes)",
                    totalBytes, blockCount, BLOCK_SIZE);
    }

    public static ArenaScratchPool getInstance()
    {
        return Holder.INSTANCE;
    }

    // Ceiling and floor for the grounded byte-budget default.  The ceiling keeps permanently-reserved
    // off-heap scratch bounded on a big-heap node; the floor keeps it usable on a small-heap node.
    private static final long DEFAULT_MAX_BYTES_CEILING = 256L * 1024 * 1024;
    private static final long DEFAULT_MAX_BYTES_FLOOR = 64L * 1024 * 1024;

    /**
     * The default byte budget when the operator does not set one explicitly.  Grounded on
     * native_transport_max_request_data_in_flight (maxMemory()/10), then clamped to
     * [64 MiB, 256 MiB].  The heap fraction is a scaling proxy: this scratch is off-heap, so the
     * ceiling stops it from tracking a large heap without bound.
     */
    private static long groundedMaxBytes()
    {
        long tenthOfHeap = Runtime.getRuntime().maxMemory() / 10;
        long capped = Math.min(tenthOfHeap, DEFAULT_MAX_BYTES_CEILING);
        return Math.max(capped, DEFAULT_MAX_BYTES_FLOOR);
    }

    /**
     * Lease a contiguous run of scratch space for one query, waiting up to the given deadline for
     * capacity.
     *
     * @param maxQueryBytes per-query cap; the run is rounded up to whole 1 MB blocks
     * @param deadlineNanos wait no later than this instant on the {@link MonotonicClock.Global#preciseTime}
     *                      timeline (typically the query's read-timeout deadline)
     * @return lease handle
     * @throws ArenaCapacityException if the request can never fit, even in an empty pool
     * @throws OverloadedException    if capacity does not free up before the deadline
     */
    public Lease lease(long maxQueryBytes, long deadlineNanos) throws ArenaCapacityException, OverloadedException
    {
        return new Lease(maxQueryBytes, deadlineNanos);
    }

    /**
     * Lease scratch space with the default deadline (now plus the read RPC timeout).  Kept for
     * callers and tests that do not carry a per-query deadline.
     */
    public Lease lease(long maxQueryBytes) throws ArenaCapacityException, OverloadedException
    {
        long deadlineNanos = MonotonicClock.Global.preciseTime.now()
                             + DatabaseDescriptor.getReadRpcTimeout(TimeUnit.NANOSECONDS);
        return new Lease(maxQueryBytes, deadlineNanos);
    }

    private long agingThresholdNanos()
    {
        return DatabaseDescriptor.getAggregationScratchAgingThreshold(TimeUnit.NANOSECONDS);
    }

    /**
     * Find the start index of the first free run of {@code runBlocks} consecutive blocks.
     * Caller must hold {@link #lock}.
     *
     * @return the start block index, or -1 if no such run is free
     */
    private int findContiguousRun(int runBlocks)
    {
        int from = freeBlocks.nextSetBit(0);
        while (from >= 0 && from + runBlocks <= blockCount)
        {
            // nextClearBit gives the first non-free block at or after 'from'.
            int firstTaken = freeBlocks.nextClearBit(from);
            if (firstTaken - from >= runBlocks)
                return from;
            from = freeBlocks.nextSetBit(firstTaken);
        }
        return -1;
    }

    /**
     * The oldest waiter whose wait has passed the aging threshold, or null if none has.  Caller
     * must hold {@link #lock}.  While an aged waiter exists, only that waiter may be admitted; this
     * reserves freed capacity for it and blocks new admissions until it runs.
     */
    private Waiter oldestAgedWaiter(long now)
    {
        long threshold = agingThresholdNanos();
        Waiter best = null;
        for (Waiter w : waiters)
        {
            if (now - w.firstFailureNanos >= threshold
                && (best == null || w.firstFailureNanos < best.firstFailureNanos))
            {
                best = w;
            }
        }
        return best;
    }

    /**
     * Mark a run occupied.  Caller must hold {@link #lock}.
     */
    private void occupy(int start, int runBlocks, long capacityBytes)
    {
        freeBlocks.clear(start, start + runBlocks);
        leasedBytes += capacityBytes;
        if (leasedBytes > leasedBytesHighWater)
            leasedBytesHighWater = leasedBytes;
    }

    /**
     * Acquire a contiguous run, blocking until one is free (and admission is allowed) or the
     * deadline passes.  Caller does NOT hold the lock.
     */
    private int acquireRun(int runBlocks, long capacityBytes, long deadlineNanos)
        throws ArenaCapacityException, OverloadedException
    {
        // A request larger than the whole pool can never be satisfied, no matter how long we wait.
        // Surface it as a capacity error naming the knob, not as transient overload.
        if (runBlocks > blockCount)
        {
            throw new ArenaCapacityException(
                String.format("Arena pool too small: request of %d bytes exceeds the whole pool of %d bytes " +
                              "(adjust cassandra.cql.arena_aggregation.max_bytes)",
                              capacityBytes, totalBytes));
        }

        lock.lock();
        try
        {
            // Fast path: a run is free and no aged query has reserved capacity.
            long now = MonotonicClock.Global.preciseTime.now();
            int start = findContiguousRun(runBlocks);
            if (start >= 0 && oldestAgedWaiter(now) == null)
            {
                occupy(start, runBlocks, capacityBytes);
                return start;
            }

            // Cannot admit right now: join the waiter set and block, anchoring aging at this first failure.
            Waiter me = new Waiter(runBlocks, now);
            waiters.add(me);
            try
            {
                while (true)
                {
                    now = MonotonicClock.Global.preciseTime.now();
                    start = findContiguousRun(runBlocks);
                    Waiter aged = oldestAgedWaiter(now);
                    if (start >= 0 && (aged == null || aged == me))
                    {
                        occupy(start, runBlocks, capacityBytes);
                        // Admitting me changes the reservation picture: wake the rest to re-evaluate.
                        capacityChanged.signalAll();
                        return start;
                    }

                    long remaining = deadlineNanos - now;
                    if (remaining <= 0)
                    {
                        overloadRejections++;
                        throw new OverloadedException(
                            String.format("Arena aggregation scratch admission timed out: could not reserve %d bytes " +
                                          "within the read timeout (%d bytes in use of %d total)",
                                          capacityBytes, leasedBytes, totalBytes));
                    }

                    // Wake no later than the deadline; if not yet aged, also wake exactly when I age
                    // in, so I can then claim reservation priority.
                    long wake = remaining;
                    long ageIn = me.firstFailureNanos + agingThresholdNanos() - now;
                    if (ageIn > 0)
                        wake = Math.min(wake, ageIn);

                    capacityChanged.awaitNanos(wake);
                }
            }
            finally
            {
                waiters.remove(me);
                // My departure may lift a reservation or free the aged slot for others.
                capacityChanged.signalAll();
            }
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            throw new OverloadedException("Interrupted while waiting for arena aggregation scratch");
        }
        finally
        {
            lock.unlock();
        }
    }

    /**
     * Lease handle for one query's arena scratch allocation.
     * Owns a fixed contiguous run of blocks.  AutoCloseable so the run is always released.
     */
    public final class Lease implements AutoCloseable
    {
        private final long capacityBytes;
        private final int firstBlock;
        private final int runBlocks;
        private boolean released;

        private Lease(long maxQueryBytes, long deadlineNanos) throws ArenaCapacityException, OverloadedException
        {
            this.runBlocks = (int) ((maxQueryBytes + BLOCK_SIZE - 1) / BLOCK_SIZE);
            this.capacityBytes = (long) runBlocks * BLOCK_SIZE;
            this.firstBlock = acquireRun(runBlocks, capacityBytes, deadlineNanos);
            this.released = false;
        }

        /**
         * The total addressable size of this lease, in bytes.
         */
        public long capacity()
        {
            return capacityBytes;
        }

        /**
         * Get a slice of this lease's contiguous space.
         *
         * @param offset offset within this lease, in bytes
         * @param size length of the slice, in bytes
         * @return memory segment slice backed by this lease's blocks
         */
        public MemorySegment slice(long offset, long size)
        {
            if (released)
                throw new IllegalStateException("Lease already released");

            if (offset < 0 || size < 0 || offset + size > capacityBytes)
                throw new IllegalArgumentException(
                    String.format("Slice [%d, %d) exceeds lease capacity %d", offset, offset + size, capacityBytes));

            long absoluteOffset = (long) firstBlock * BLOCK_SIZE + offset;
            return backingSegment.asSlice(absoluteOffset, size);
        }

        /**
         * Release the run back to the pool.  Zeroes the blocks first so no residual data can leak
         * to the next tenant.  MUST be called on every path (success and exception).
         */
        @Override
        public void close()
        {
            if (released)
                return;

            lock.lock();
            try
            {
                backingSegment.asSlice((long) firstBlock * BLOCK_SIZE, capacityBytes).fill((byte) 0);
                freeBlocks.set(firstBlock, firstBlock + runBlocks);
                leasedBytes -= capacityBytes;
                released = true;
                // Freed capacity may admit a waiter (or the reserved aged query).
                capacityChanged.signalAll();
            }
            finally
            {
                lock.unlock();
            }
        }
    }

    /**
     * A pending lease request that has failed admission at least once.  Its first-failure time
     * anchors the aging clock.
     */
    private static final class Waiter
    {
        final int runBlocks;
        final long firstFailureNanos;

        Waiter(int runBlocks, long firstFailureNanos)
        {
            this.runBlocks = runBlocks;
            this.firstFailureNanos = firstFailureNanos;
        }
    }

    /**
     * Get current pool statistics (for testing/monitoring).
     */
    public PoolStats getStats()
    {
        lock.lock();
        try
        {
            return new PoolStats(totalBytes, leasedBytes, totalBytes - leasedBytes,
                                 leasedBytesHighWater, waiters.size(), overloadRejections);
        }
        finally
        {
            lock.unlock();
        }
    }

    public static class PoolStats
    {
        public final long totalBytes;
        public final long leasedBytes;
        public final long freeBytes;
        public final long leasedBytesHighWater;
        public final int waiterCount;
        public final long overloadRejections;

        PoolStats(long totalBytes, long leasedBytes, long freeBytes, long leasedBytesHighWater,
                  int waiterCount, long overloadRejections)
        {
            this.totalBytes = totalBytes;
            this.leasedBytes = leasedBytes;
            this.freeBytes = freeBytes;
            this.leasedBytesHighWater = leasedBytesHighWater;
            this.waiterCount = waiterCount;
            this.overloadRejections = overloadRejections;
        }
    }
}
