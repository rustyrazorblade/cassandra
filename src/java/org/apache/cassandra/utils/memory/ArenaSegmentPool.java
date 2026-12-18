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

package org.apache.cassandra.utils.memory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The node-global segment pool for arena-backed memtables, modelled on G1's region heap.
 *
 * <p><b>One arena, allocated whole, up front.</b>  A single shared {@link Arena} backs the whole node's off-heap
 * memtable heap.  The constructor allocates the entire {@code capacity} as one {@link MemorySegment} at once, so
 * the node reserves and commits its whole memtable budget on startup.  The pool then carves that one block into
 * fixed-granularity <em>regions</em> ({@link Region}) with {@link MemorySegment#asSlice}; a region is
 * {@code k × baseSize} bytes, from one base unit up to {@code maxSegmentSize}.  Base size is the region
 * granularity, like a G1 region size; an ordinary allocation lives in a one-unit region, and a value too big for
 * that occupies a contiguous multi-unit region, the analogue of a G1 humongous allocation.  There is exactly one
 * arena per node: an arena per table or per memtable would be strictly wrong, because it would free and re-fault
 * its memory on every flush and pay a shared-arena close handshake each time.
 *
 * <p><b>Regions are assigned, not owned.</b>  A memtable's {@link ArenaAllocator} draws regions from this pool
 * with {@link #acquire(int)} as it fills, and returns them with {@link #release(Region)} when the memtable is
 * discarded.  A returned region goes on a node-wide free list keyed by its unit count and is reassigned to the
 * next memtable of any table, exactly as a collected G1 region returns to the free list for any role.  So a
 * table's working set is reused across its flush cycles and the arena is closed once, at node shutdown, never per
 * flush.
 *
 * <p><b>Carve cursor and reuse.</b>  A region comes first from the free list of its unit class; if none is free,
 * {@link #carve} bumps a cursor into the one whole block and slices a fresh region.  The whole block is already
 * committed, so carving is a pointer bump, not a system call.  The cursor only moves forward, so a run of freed
 * one-unit regions cannot coalesce to satisfy a later multi-unit request; that is the same humongous
 * fragmentation G1 accepts, and multi-unit regions are the rare oversize-value path.
 *
 * <p><b>Concurrency.</b>  Many memtables on many threads acquire and release regions at once.  The free list is a
 * concurrent map of lock-free queues, and {@link #carve} is a compare-and-set loop, so the pool has no lock on
 * its hot path.  Per-region bump allocation lives in the front-end ({@link ArenaAllocator}), not here, so the
 * pool is contended only on region turnover, not on every allocation.
 *
 * <p>The pool hands back a raw absolute address off a region's base via {@link Region#addressAt(long)}.  This is
 * the same address model as {@code NativeAllocator}; see {@link ArenaAllocator} for the use-after-free contract.
 */
public class ArenaSegmentPool implements AutoCloseable
{
    public static final long DEFAULT_BASE_SIZE = 1L << 20;         // 1 MiB region granularity
    public static final long DEFAULT_MAX_SEGMENT_SIZE = 64L << 20; // 64 MiB, k_max = 64
    public static final int DEFAULT_SEGMENT_UNITS = 1;             // ordinary requests take one base unit
    public static final int DEFAULT_ALIGNMENT = 8;

    private final Arena backing;
    private final MemorySegment whole;     // the entire capacity, allocated once, up front
    private final long capacity;
    private final long baseSize;
    private final long maxSegmentSize;
    private final int maxSegmentUnits;      // k_max
    private final int defaultSegmentUnits;  // k for an ordinary acquire
    private final int alignment;

    /** Bytes carved from the whole block into regions so far.  Bounded by capacity; only moves forward. */
    private final AtomicLong carvedBytes = new AtomicLong(0);

    /** Reusable free regions, keyed by unit count for exact-class reuse. */
    private final Map<Integer, Queue<Region>> freeByUnits = new ConcurrentHashMap<>();

    /** Base units currently assigned to some memtable (acquired and not yet released).  Node pressure signal. */
    private final AtomicLong assignedUnits = new AtomicLong(0);
    private final AtomicLong peakAssignedUnits = new AtomicLong(0);

    private final AtomicBoolean closed = new AtomicBoolean(false);

    public ArenaSegmentPool(long capacity)
    {
        this(capacity, DEFAULT_BASE_SIZE, DEFAULT_MAX_SEGMENT_SIZE, DEFAULT_SEGMENT_UNITS, DEFAULT_ALIGNMENT);
    }

    public ArenaSegmentPool(long capacity, long baseSize, long maxSegmentSize, int defaultSegmentUnits, int alignment)
    {
        if (capacity <= 0)
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        if (alignment <= 0 || (alignment & (alignment - 1)) != 0)
            throw new IllegalArgumentException("alignment must be a positive power of two: " + alignment);
        if (baseSize <= 0 || (baseSize & (baseSize - 1)) != 0)
            throw new IllegalArgumentException("baseSize must be a positive power of two: " + baseSize);
        if (baseSize % alignment != 0)
            throw new IllegalArgumentException("baseSize must be a multiple of alignment: " + baseSize);
        if (maxSegmentSize <= 0 || maxSegmentSize % baseSize != 0)
            throw new IllegalArgumentException("maxSegmentSize must be a positive multiple of baseSize: " + maxSegmentSize);
        if (capacity % baseSize != 0)
            throw new IllegalArgumentException("capacity must be a multiple of baseSize: " + capacity);

        this.maxSegmentUnits = (int) (maxSegmentSize / baseSize);
        if (defaultSegmentUnits < 1 || defaultSegmentUnits > maxSegmentUnits)
            throw new IllegalArgumentException(
                "defaultSegmentUnits must be in [1, " + maxSegmentUnits + "]: " + defaultSegmentUnits);

        this.capacity = capacity;
        this.baseSize = baseSize;
        this.maxSegmentSize = maxSegmentSize;
        this.defaultSegmentUnits = defaultSegmentUnits;
        this.alignment = alignment;
        this.backing = Arena.ofShared();
        this.whole = backing.allocate(capacity, alignment); // the whole budget, reserved and committed up front
    }

    /**
     * Acquire a region big enough for {@code size} bytes and return it, or {@code null} if the node budget is
     * spent.  Prefers a {@code defaultSegmentUnits}-sized region so ordinary requests all take the same class and
     * pack together, but never smaller than the request needs; if the preferred size cannot be carved it falls
     * back to the minimum the request needs.  The caller (the memtable front-end) then bump-allocates within the
     * region and, when the region fills, acquires another.
     *
     * @throws IllegalArgumentException if {@code size <= 0} or {@code size > maxSegmentSize}
     */
    public Region acquire(int size)
    {
        if (size <= 0)
            throw new IllegalArgumentException("size must be positive: " + size);
        if (size > maxSegmentSize)
            throw new IllegalArgumentException(
                "size " + size + " exceeds maxSegmentSize " + maxSegmentSize + "; one value must fit one region");
        if (closed.get())
            throw new IllegalStateException("pool is closed");

        int needUnits = (int) ((size + baseSize - 1) / baseSize); // ceil; >= 1 because size > 0
        int prefUnits = Math.min(maxSegmentUnits, Math.max(defaultSegmentUnits, needUnits));
        Region r = acquireExactly(prefUnits);
        if (r != null)
            return r;
        if (prefUnits != needUnits)
            return acquireExactly(needUnits);
        return null;
    }

    /** Reuse a pooled free region of exactly {@code units} base units, else carve a fresh one from the whole block. */
    private Region acquireExactly(int units)
    {
        Queue<Region> pool = freeByUnits.get(units);
        if (pool != null)
        {
            Region reused = pool.poll();
            if (reused != null)
            {
                reused.reset();
                recordAssigned(units);
                return reused;
            }
        }
        long bytes = (long) units * baseSize;
        long offset = carve(bytes);
        if (offset < 0)
            return null;
        MemorySegment mem = whole.asSlice(offset, bytes); // a view into the one whole block; no new commit
        recordAssigned(units);
        return new Region(mem, bytes, units);
    }

    /**
     * Return a region to the node free list for reuse by the next memtable of any table.  The caller must have
     * quiesced writers to the region first (the flush read barrier), exactly as a G1 region returns only after
     * its evacuation completes.
     */
    public void release(Region region)
    {
        assignedUnits.addAndGet(-region.units);
        freePool(region.units).add(region);
    }

    private Queue<Region> freePool(int units)
    {
        return freeByUnits.computeIfAbsent(units, k -> new ConcurrentLinkedQueue<>());
    }

    /** Atomically bump the carve cursor by {@code bytes} and return the offset, or {@code -1} if the block is spent. */
    private long carve(long bytes)
    {
        while (true)
        {
            long cur = carvedBytes.get();
            long next = cur + bytes;
            if (next > capacity)
                return -1;
            if (carvedBytes.compareAndSet(cur, next))
                return cur;
        }
    }

    private void recordAssigned(int units)
    {
        long now = assignedUnits.addAndGet(units);
        long prev;
        while (now > (prev = peakAssignedUnits.get()))
            if (peakAssignedUnits.compareAndSet(prev, now))
                return;
    }

    // ------------------------------------------------------------------ accounting

    /** The whole node budget, allocated and committed up front at construction. */
    public long committedBytes()
    {
        return capacity;
    }

    /** Bytes carved from the whole block into regions so far; only moves forward, freed regions are pooled. */
    public long carvedBytes()
    {
        return carvedBytes.get();
    }

    /** Base units currently assigned to a memtable (acquired, not released).  The node pressure signal. */
    public long assignedUnits()
    {
        return assignedUnits.get();
    }

    /** Lifetime high-water of {@link #assignedUnits()}; not reset on release.  RSS reasoning. */
    public long peakAssignedUnits()
    {
        return peakAssignedUnits.get();
    }

    public long capacity()
    {
        return capacity;
    }

    /** Base-unit capacity of the pool: {@code capacity / baseSize}. */
    public long capacityUnits()
    {
        return capacity / baseSize;
    }

    public long baseSize()
    {
        return baseSize;
    }

    public long maxSegmentSize()
    {
        return maxSegmentSize;
    }

    public int maxSegmentUnits()
    {
        return maxSegmentUnits;
    }

    public int defaultSegmentUnits()
    {
        return defaultSegmentUnits;
    }

    public int alignment()
    {
        return alignment;
    }

    @Override
    public void close()
    {
        // Idempotent.  Frees the whole node arena in one shared-arena handshake.  In production this happens only
        // at node shutdown; tests use it to release the reservation.  The caller must quiesce all writers first.
        if (closed.compareAndSet(false, true))
            backing.close();
    }

    static long align(long value, int alignment)
    {
        return (value + (alignment - 1)) & ~((long) alignment - 1);
    }

    /**
     * A region carved from the one whole block.  A memtable bumps a lock-free pointer within it and reads back
     * the absolute native address of each allocation via {@link #addressAt(long)}.  A region is reset and reused
     * across memtables; {@code units} is its size in base units, the key under which the pool reuses it.
     */
    public static final class Region
    {
        private final MemorySegment mem;
        private final long baseAddress;
        private final long limit;
        private final int units;
        private final AtomicLong next;

        Region(MemorySegment mem, long limit, int units)
        {
            this.mem = mem;
            this.baseAddress = mem.address();
            this.limit = limit;
            this.units = units;
            this.next = new AtomicLong(0);
        }

        /**
         * Bump {@code size} aligned bytes and return the absolute native address of the payload, or {@code -1} if
         * the region cannot fit it (the front-end then acquires another region).
         */
        long bump(int size, int alignment)
        {
            while (true)
            {
                long cur = next.get();
                long aligned = align(cur, alignment);
                long end = aligned + size;
                if (end > limit)
                    return -1;
                if (next.compareAndSet(cur, end))
                    return baseAddress + aligned;
            }
        }

        /** The absolute native address at {@code offset} within this region.  Bounds are the caller's to keep. */
        long addressAt(long offset)
        {
            return baseAddress + offset;
        }

        /** The backing slice, for callers that want a bounds-checked {@link MemorySegment} view instead of a raw address. */
        MemorySegment memory()
        {
            return mem;
        }

        int units()
        {
            return units;
        }

        /** Unused bytes above the bump cursor: the tail this region carved but never handed out. */
        long tailWaste()
        {
            return limit - next.get();
        }

        void reset()
        {
            next.set(0);
        }
    }
}
