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
import java.lang.foreign.ValueLayout;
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
 * Holds ONE shared backing segment and sub-allocates fixed 256 KiB blocks via thread-safe lease/release.
 *
 * <p>Each lease reserves ANY set of free blocks, sized to the per-query cap; the blocks need not be
 * contiguous.  A lease presents its blocks as a single flat logical space: a logical offset {@code k}
 * maps to {@code blockIndices[k >>> SHIFT]} at in-block offset {@code k & MASK}.  This is a composite
 * (scatter-gather) view over fixed power-of-two blocks; FFM gives no join of segments, so the lease
 * builds the addressing itself.  The one hazard is a read that straddles a block boundary, so
 * {@link ArenaRowBuffer} places every row straddle-free and {@link Lease#slice} rejects a straddling
 * request.
 *
 * <p>Because the lease no longer needs a contiguous run, layout fragmentation of the free list can
 * never block a lease that the total free bytes could satisfy.  This is the segmentation payoff: it
 * removes fragmentation as a source of starvation for a large query.
 *
 * <p>All leases round to whole blocks, so the pool never fragments at the block level: it holds
 * {@code floor(totalBytes / BLOCK_SIZE)} interchangeable blocks.  Blocks are zeroed on release, so a
 * lease never observes a prior tenant's bytes.
 *
 * <p>Enforces the atomic invariant: sum(live leased bytes) &lt;= totalBytes.
 *
 * <h2>Admission gate</h2>
 * The pool is bounded by BYTES, not by a thread count.  When too few blocks are free, a caller WAITS
 * on the pool instead of failing immediately or spinning.  A caller that cannot be admitted by its
 * deadline (the query's remaining read timeout) is rejected with {@link OverloadedException} so
 * drivers back off.
 *
 * <h2>Anti-starvation aging</h2>
 * A large query needs many blocks; a stream of small queries can keep the free block count below its
 * need and starve it forever.  To bound that, each waiting query records the time of its FIRST
 * admission failure.  Small queries may bypass a waiting large query (better throughput) only until
 * the large query's wait passes the aging threshold
 * ({@link DatabaseDescriptor#getAggregationScratchAgingThreshold}).  Past the threshold the pool
 * reserves freed blocks for the oldest aged query and admits no new query until that one runs.  The
 * threshold is an ABSOLUTE duration measured from the first failure, not a fraction of the timeout
 * and not a bypass count.  Admission is by block COUNT; the contiguous-run requirement is gone, so
 * aging is the only remaining ordering concern.
 */
public final class ArenaScratchPool
{
    private static final Logger logger = LoggerFactory.getLogger(ArenaScratchPool.class);
    private static final int BLOCK_SIZE = 256 * 1024; // 256 KiB blocks
    private static final int SHIFT = Integer.numberOfTrailingZeros(BLOCK_SIZE); // log2(BLOCK_SIZE)
    private static final long MASK = BLOCK_SIZE - 1L;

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
     * Lease scratch space for one query, waiting up to the given deadline for capacity.  The lease
     * takes any free blocks; they need not be contiguous.
     *
     * @param maxQueryBytes per-query cap; rounded up to whole 256 KiB blocks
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
     * The number of free blocks.  Caller must hold {@link #lock}.  A request of {@code runBlocks}
     * can be admitted when this is at least {@code runBlocks}; the blocks need not be contiguous.
     */
    private int freeBlockCount()
    {
        return freeBlocks.cardinality();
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
     * Take {@code runBlocks} free blocks (any indices, not necessarily contiguous) and mark them
     * occupied.  Caller must hold {@link #lock} and must have checked {@link #freeBlockCount} first.
     *
     * @return the taken block indices, in ascending order
     */
    private int[] takeBlocks(int runBlocks, long capacityBytes)
    {
        int[] indices = new int[runBlocks];
        int b = freeBlocks.nextSetBit(0);
        for (int i = 0; i < runBlocks; i++)
        {
            indices[i] = b;
            freeBlocks.clear(b);
            b = freeBlocks.nextSetBit(b + 1);
        }
        leasedBytes += capacityBytes;
        if (leasedBytes > leasedBytesHighWater)
            leasedBytesHighWater = leasedBytes;
        return indices;
    }

    /**
     * Acquire {@code runBlocks} free blocks, blocking until enough are free (and admission is
     * allowed) or the deadline passes.  The blocks need not be contiguous.  Caller does NOT hold the
     * lock.
     */
    private int[] acquireBlocks(int runBlocks, long capacityBytes, long deadlineNanos)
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
            // Fast path: enough blocks are free and no aged query has reserved capacity.
            long now = MonotonicClock.Global.preciseTime.now();
            if (freeBlockCount() >= runBlocks && oldestAgedWaiter(now) == null)
            {
                return takeBlocks(runBlocks, capacityBytes);
            }

            // Cannot admit right now: join the waiter set and block, anchoring aging at this first failure.
            Waiter me = new Waiter(runBlocks, now);
            waiters.add(me);
            try
            {
                while (true)
                {
                    now = MonotonicClock.Global.preciseTime.now();
                    Waiter aged = oldestAgedWaiter(now);
                    if (freeBlockCount() >= runBlocks && (aged == null || aged == me))
                    {
                        int[] indices = takeBlocks(runBlocks, capacityBytes);
                        // Admitting me changes the reservation picture: wake the rest to re-evaluate.
                        capacityChanged.signalAll();
                        return indices;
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
     * Owns a set of blocks (any indices, not necessarily contiguous) and presents them as one flat
     * logical space.  A logical offset {@code k} maps to logical block {@code k >>> SHIFT} at in-block
     * offset {@code k & MASK}; logical block {@code i} is physical block {@code blockIndices[i]}.
     * AutoCloseable so the blocks are always released.
     */
    public final class Lease implements AutoCloseable
    {
        private final long capacityBytes;
        private final int[] blockIndices;
        private final int runBlocks;
        private boolean released;

        private Lease(long maxQueryBytes, long deadlineNanos) throws ArenaCapacityException, OverloadedException
        {
            this.runBlocks = (int) ((maxQueryBytes + BLOCK_SIZE - 1) / BLOCK_SIZE);
            this.capacityBytes = (long) runBlocks * BLOCK_SIZE;
            this.blockIndices = acquireBlocks(runBlocks, capacityBytes, deadlineNanos);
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
         * The fixed block size of the pool, in bytes.  A caller uses this to place data straddle-free
         * so every slice stays inside one block.
         */
        public int blockSize()
        {
            return BLOCK_SIZE;
        }

        /**
         * Get a slice of this lease's logical space.  The slice must lie inside a single block; a
         * request that would straddle a block boundary is rejected.  {@link ArenaRowBuffer} places
         * rows straddle-free, so every legitimate read maps to one block.
         *
         * @param offset logical offset within this lease, in bytes
         * @param size length of the slice, in bytes
         * @return memory segment slice backed by one of this lease's blocks
         */
        public MemorySegment slice(long offset, long size)
        {
            return backingSegment.asSlice(absoluteOffset(offset, size), size);
        }

        /**
         * Read a native, unaligned 4-byte int at logical {@code offset} straight off the backing
         * segment, without allocating a slice.  Used on the hot sort-compare path for the per-column
         * length prefixes, where a {@link #slice} would allocate a {@code NativeMemorySegmentImpl}
         * on every read.  The bytes read are identical to
         * {@code slice(offset, 4).get(JAVA_INT_UNALIGNED, 0)}.
         */
        public int getInt(long offset)
        {
            return backingSegment.get(ValueLayout.JAVA_INT_UNALIGNED, absoluteOffset(offset, Integer.BYTES));
        }

        /**
         * Copy {@code size} bytes at logical {@code offset} into {@code dst} at {@code dstOffset},
         * reading straight off the backing segment with no slice allocation.  Used on the hot
         * sort-compare path to pull a column's value bytes into reusable on-heap scratch.
         */
        public void copyTo(long offset, int size, byte[] dst, int dstOffset)
        {
            MemorySegment.copy(backingSegment, ValueLayout.JAVA_BYTE, absoluteOffset(offset, size), dst, dstOffset, size);
        }

        /**
         * Map a logical {@code [offset, offset + size)} range to an absolute offset in the backing
         * segment, validating lease bounds and the single-block (straddle-free) invariant.  Shared by
         * {@link #slice}, {@link #getInt} and {@link #copyTo}.
         */
        private long absoluteOffset(long offset, long size)
        {
            if (released)
                throw new IllegalStateException("Lease already released");

            if (offset < 0 || size < 0 || offset + size > capacityBytes)
                throw new IllegalArgumentException(
                    String.format("Slice [%d, %d) exceeds lease capacity %d", offset, offset + size, capacityBytes));

            int logicalBlock = (int) (offset >>> SHIFT);
            long offsetInBlock = offset & MASK;
            if (offsetInBlock + size > BLOCK_SIZE)
                throw new IllegalArgumentException(
                    String.format("Slice [%d, %d) straddles a block boundary (block size %d)",
                                  offset, offset + size, BLOCK_SIZE));

            return (long) blockIndices[logicalBlock] * BLOCK_SIZE + offsetInBlock;
        }

        /**
         * Release the blocks back to the pool.  Zeroes each block first so no residual data can leak
         * to the next tenant.  MUST be called on every path (success and exception).
         *
         * <p>The zeroing runs OFF the pool lock.  A block stays owned by this lease until the locked
         * section below sets its free bit; {@link #acquireBlocks} only hands out set (free) bits, so
         * no other lease can observe a block while this thread zeroes it.  Zeroing before the free bit
         * is set preserves the invariant that a lease never reads a prior tenant's bytes, yet keeps
         * the lock hold time down to the bit-set loop rather than a full-capacity memset.  This stops
         * every release from serializing behind a wipe, which is the main throughput limit under
         * concurrent-query contention.
         */
        @Override
        public void close()
        {
            if (released)
                return;

            // Guard against a double close before any work; a lease is closed by its single owner.
            released = true;

            // Zero every block while it is still privately owned (its free bit is clear), off the lock.
            for (int block : blockIndices)
                backingSegment.asSlice((long) block * BLOCK_SIZE, BLOCK_SIZE).fill((byte) 0);

            lock.lock();
            try
            {
                // Only now, after zeroing, publish the blocks as free.
                for (int block : blockIndices)
                    freeBlocks.set(block);
                leasedBytes -= capacityBytes;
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
