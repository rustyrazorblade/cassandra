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

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.NativeClustering;
import org.apache.cassandra.db.NativeDecoratedKey;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.NativeCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.OpOrder.Group;
import org.apache.cassandra.utils.memory.ArenaSegmentPool.Region;

/**
 * The per-memtable front-end of the arena allocator.  It draws {@link Region}s from the node-global
 * {@link ArenaSegmentPool} and bump-allocates cell and clustering storage within them.
 *
 * <p><b>Regions are assigned, not owned (the G1 model).</b>  There is one {@code Arena} per node, held by the
 * pool; a region is a slice of that one arena, assigned to this memtable while it is live.  As a stripe's current
 * region fills, this allocator acquires another from the pool; on discard it returns its held regions to the pool
 * for the next memtable of any table to reuse.  It never closes the arena and never frees a region to the OS,
 * exactly as a collected G1 region returns to the free list rather than to the kernel.
 *
 * <p><b>Address model.</b>  {@link #allocate(int, OpOrder.Group)} returns a raw absolute native address, exactly
 * as {@link NativeAllocator} does, so {@link NativeCell} and {@link NativeClustering} read and write the region's
 * memory through {@code MemoryUtil}/{@code Unsafe} with no change.  The address comes straight off the region's
 * base; it is valid only until the memtable is discarded.  This path therefore has malloc-class use-after-free
 * semantics: a stale address dereferenced after the region is reused reads another memtable's data, and after the
 * arena is closed faults hard (a SEGV).  Temporal safety comes from the flush protocol, not from the allocator:
 * {@code ColumnFamilyStore.Flush.reclaim} awaits the read barrier before it discards the memtable, and escaping
 * references are deep-copied on heap by {@link EnsureOnHeap.CloneToHeap}.
 *
 * <p><b>Fallback for outsized or over-budget requests.</b>  A single value larger than the pool's
 * {@code maxSegmentSize}, or a request the pool cannot satisfy because the node budget is spent, falls back to a
 * direct {@code malloc} for that one allocation, freed on discard, so a caller never receives an invalid address.
 * {@link ArenaPool} sizes the pool so neither case arises in normal operation: {@code maxSegmentSize} is at least
 * {@code max_mutation_size}, and the budget is the node off-heap limit, which the clean threshold flushes well
 * before it fills.
 *
 * <p><b>Scope.</b>  This allocator targets the trie memtable, which stores partition keys as trie paths and never
 * clones a {@link DecoratedKey} through the allocator.  {@link #clone(DecoratedKey, OpOrder.Group)} is still
 * implemented, because the skip-list memtable clones keys through the configured allocator; it writes a
 * {@link NativeDecoratedKey} into arena memory.
 *
 * <p><b>Concurrency.</b>  Many writer threads share one instance.  The within-region bump and region
 * installation are lock-free, and {@code current} regions are striped so a single bump counter does not become a
 * cache-line hot spot.  {@link #setDiscarded()} requires the caller to quiesce writers first (the flush read
 * barrier).
 */
public class ArenaAllocator extends MemtableAllocator implements AddressBasedAllocator
{
    private final ArenaSegmentPool pool;
    private final EnsureOnHeap.CloneToHeap cloneToHeap = new EnsureOnHeap.CloneToHeap();

    private final int stripes;
    private final int stripeShift;

    /** The current bump region per stripe; a thread bumps into current[threadStripe]. */
    private final AtomicReferenceArray<Region> current;

    /** Regions assigned to this memtable, returned to the pool in bulk on discard. */
    private final ConcurrentLinkedQueue<Region> held = new ConcurrentLinkedQueue<>();

    private final LongAdder liveBytes = new LongAdder();   // payload bytes handed out
    private final LongAdder heldUnits = new LongAdder();   // base units of regions assigned to this memtable

    /** Direct-malloc allocations for the rare outsized or over-budget request; freed on discard. */
    private final ConcurrentLinkedQueue<Long> oversizeFallback = new ConcurrentLinkedQueue<>();

    protected ArenaAllocator(ArenaPool pool)
    {
        super(pool.onHeap.newAllocator(), pool.offHeap.newAllocator());
        this.pool = pool.segmentPool();
        this.stripes = defaultStripes();
        this.stripeShift = 64 - Integer.numberOfTrailingZeros(stripes);
        this.current = new AtomicReferenceArray<>(stripes);
    }

    public EnsureOnHeap ensureOnHeap()
    {
        return cloneToHeap;
    }

    /**
     * Allocate {@code size} bytes off-heap and return the raw absolute native address of the payload.  The
     * account is charged the true {@code size}; the pool is asked for at least one byte so a zero-size request
     * still yields a valid, writable address.  See the class note on the address model and its lifetime.
     */
    public long allocate(int size, OpOrder.Group opGroup)
    {
        assert size >= 0;
        offHeap().allocate(size);

        int need = Math.max(1, size);
        if (need > pool.maxSegmentSize())
            return allocateFallback(need); // one value larger than a region: guarded, near-dead path

        int stripe = stripeFor();
        Region r = current.get(stripe);
        if (r != null)
        {
            long address = r.bump(need, pool.alignment());
            if (address != -1)
            {
                liveBytes.add(need);
                return address;
            }
        }
        return allocateFromNewRegion(stripe, need);
    }

    private long allocateFromNewRegion(int stripe, int need)
    {
        while (true)
        {
            // Another thread may already have installed a fresh region for this stripe; try it first.
            Region cur = current.get(stripe);
            if (cur != null)
            {
                long address = cur.bump(need, pool.alignment());
                if (address != -1)
                {
                    liveBytes.add(need);
                    return address;
                }
            }

            Region fresh = pool.acquire(need);
            if (fresh == null)
            {
                // The pool budget is spent.  A racing winner may still publish a region it acquired just before
                // the budget emptied; if current advanced past the full region we failed on, loop back and bump
                // the new one.  Otherwise fall back to a direct malloc for this one value; the pool's clean
                // threshold should flush a memtable long before we reach here.  This terminates: no new region
                // can be acquired, so current advances only a bounded number of times.
                Region now = current.get(stripe);
                if (now != null && now != cur)
                    continue;
                return allocateFallback(need);
            }

            if (current.compareAndSet(stripe, cur, fresh))
            {
                // We won the swap: this region is now shared for the stripe.  Record it for bulk release and
                // count its units, then loop and bump into it through the fast path above.
                held.add(fresh);
                heldUnits.add(fresh.units());
            }
            else
            {
                // We lost the race: another thread installed a region.  Return our unused region to the pool
                // instead of stranding it, then retry.
                pool.release(fresh);
            }
        }
    }

    private long allocateFallback(int size)
    {
        long address = MemoryUtil.allocate(size);
        oversizeFallback.add(address);
        return address;
    }

    private int stripeFor()
    {
        // Fibonacci (multiplicative) hash, then take the top bits.  A plain threadId() & (stripes - 1) collapses
        // congruent thread ids; mixing first spreads them.  The final mask makes the stripes == 1 case
        // (stripeShift == 64) return 0 safely.
        long mixed = Thread.currentThread().threadId() * 0x9E3779B97F4A7C15L;
        return (int) ((mixed >>> stripeShift) & (stripes - 1));
    }

    /** The default stripe count: the next power of two at or above the CPU count, clamped to [8, 64]. */
    private static int defaultStripes()
    {
        int cpus = Runtime.getRuntime().availableProcessors();
        int pow2 = Integer.highestOneBit(Math.max(1, cpus - 1)) << 1; // smallest power of two >= cpus
        return Math.max(8, Math.min(64, pow2));
    }

    /** Payload bytes handed out and not yet discarded.  Eventually consistent under load. */
    public long liveBytes()
    {
        return liveBytes.sum();
    }

    /** Base units of regions assigned to this memtable.  The per-memtable flush-victim signal. */
    public long heldUnits()
    {
        return heldUnits.sum();
    }

    @Override
    public Cloner cloner(Group opGroup)
    {
        return new ArenaCloner(this, opGroup);
    }

    public Row.Builder rowBuilder(OpOrder.Group opGroup)
    {
        return new CloningBTreeRowBuilder(opGroup, this);
    }

    /**
     * Clone a {@link DecoratedKey} into arena memory as a {@link NativeDecoratedKey}.  The trie memtable stores
     * partition keys as trie paths and never reaches this path, but the skip-list memtable clones a key through
     * the configured allocator (including at class-load time, when it estimates row overhead), so the operation
     * must be real, not a stub.  {@link NativeDecoratedKey} reads and writes through the same raw absolute address
     * model this allocator returns from {@link #allocate(int, OpOrder.Group)}.
     */
    public DecoratedKey clone(DecoratedKey key, OpOrder.Group writeOp)
    {
        return new NativeDecoratedKey(key.getToken(), this, writeOp, key.getKey());
    }

    @Override
    public void setDiscarded()
    {
        // The caller quiesced writers (the flush read barrier) before this runs, so returning the regions is
        // safe.  Drop the stripe pointers, return this memtable's held regions to the node pool for reuse, then
        // free the direct-malloc fallbacks.  The node arena is NOT closed; it lives for the node's lifetime.
        for (int i = 0; i < stripes; i++)
            current.set(i, null);

        Region r;
        while ((r = held.poll()) != null)
            pool.release(r);

        Long address;
        while ((address = oversizeFallback.poll()) != null)
            MemoryUtil.free(address);

        super.setDiscarded();
    }

    private static class CloningBTreeRowBuilder extends BTreeRow.Builder
    {
        final OpOrder.Group writeOp;
        final ArenaAllocator allocator;

        private CloningBTreeRowBuilder(OpOrder.Group writeOp, ArenaAllocator allocator)
        {
            super(true);
            this.writeOp = writeOp;
            this.allocator = allocator;
        }

        @Override
        public void newRow(Clustering<?> clustering)
        {
            if (clustering != Clustering.STATIC_CLUSTERING)
                clustering = new NativeClustering(allocator, writeOp, clustering);
            super.newRow(clustering);
        }

        @Override
        public void addCell(Cell<?> cell)
        {
            super.addCell(NativeCell.build(allocator, writeOp, cell));
        }
    }

    /**
     * The context-aware cloner.  A copy of {@code NativeAllocator.NativeCloner}: it allocates one estimated block
     * up front and bump-packs a row's clusterings and cells into it, so a whole row lands contiguously in one
     * region.  Copying the proven, isolated native cloner is lower risk for this first cut than refactoring the
     * shared native path; extracting a common {@code AddressBasedCloner} is a follow-up.
     */
    private static class ArenaCloner implements Cloner, AddressBasedAllocator
    {
        private final ArenaAllocator allocator;
        private final Group opGroup;

        private final long address;
        private final int limit;
        private int offset = 0;

        private ArenaCloner(ArenaAllocator allocator, Group opGroup)
        {
            this(allocator, opGroup, 0);
        }

        private ArenaCloner(ArenaAllocator allocator, Group opGroup, int size)
        {
            this.allocator = allocator;
            this.opGroup = opGroup;
            this.limit = size;
            this.address = size > 0 ? allocator.allocate(size, opGroup) : -1;
        }

        @Override
        public DecoratedKey clone(DecoratedKey key)
        {
            return allocator.clone(key, opGroup);
        }

        @Override
        public Clustering<?> clone(Clustering<?> clustering)
        {
            if (clustering != Clustering.STATIC_CLUSTERING)
                return new NativeClustering(this, opGroup, clustering);

            return Clustering.STATIC_CLUSTERING;
        }

        @Override
        public int estimateCloneSize(Clustering<?> clustering)
        {
            return NativeClustering.estimateAllocationSize(clustering);
        }

        @Override
        public Cell<?> clone(Cell<?> cell)
        {
            return NativeCell.build(this, opGroup, cell);
        }

        @Override
        public int estimateCloneSize(Cell<?> cell)
        {
            return NativeCell.estimateAllocationSize(cell);
        }

        @Override
        public boolean isContextAwareCloningSupported()
        {
            return true;
        }

        @Override
        public Cloner createContextAwareCloner(int estimatedCloneSize)
        {
            return new ArenaCloner(this.allocator, this.opGroup, estimatedCloneSize);
        }

        public long allocate(int sizeToAllocate, Group opGroup)
        {
            // Single-threaded within one row build, so no synchronisation is needed.  Bump within the pre-sized
            // block; overflow (an under-estimate) falls back to a fresh allocator allocation.
            if (offset + sizeToAllocate <= limit)
            {
                long result = address + offset;
                offset += sizeToAllocate;
                return result;
            }
            return allocator.allocate(sizeToAllocate, opGroup);
        }

        @Override
        public void adjustUnused()
        {
            int remaining = limit - offset;
            if (remaining > 0)
            {
                allocator.offHeap().adjust(-remaining);
                offset += remaining;
            }
        }
    }
}
