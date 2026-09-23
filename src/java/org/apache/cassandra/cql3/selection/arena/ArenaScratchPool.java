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
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.metrics.CepGuardrailMetrics;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;

/**
 * Program-lifetime scratch pool for arena aggregation.
 * Reserves ONE backing region with an anonymous {@code mmap} and carves it into UNIFORM, interchangeable
 * WINDOWS.  The reservation costs address space, not RAM: the kernel commits a page only on first touch,
 * so the pool never pre-commits its whole budget.
 *
 * <p>A query acquires a {@link QueryScratch}, the per-query owner.  It hands out one {@link ScratchSpace},
 * the allocation unit.  Every acquire draws exactly ONE window from a recycled free list, whatever the
 * per-query cap: there are no size classes and no promotion path.  A tiny query reserves a full window but
 * commits almost nothing; a large query commits up to the cap in the same shape.  Recycled windows keep
 * their pages warm; a window left idle longer than {@code idle_trim_seconds} is decommitted (madvise, not
 * unmap), so it refaults on next use.
 *
 * <p>A window is a single CONTIGUOUS run of the reservation, sized to {@code window_bytes}, so a slice at
 * any offset maps to real contiguous memory: there is no scatter-gather and no straddle hazard.  Windows
 * are zeroed on release (only the touched extents, off the pool lock) so a window never observes a prior
 * tenant's bytes and lazy commit is preserved.
 *
 * <h2>Admission gate</h2>
 * The pool is bounded by COMMITTED RAM, not by a count of windows.  It reserves {@code max_concurrent_windows}
 * windows at startup with MAP_NORESERVE; the reservation costs virtual address space, not RAM, because pages
 * commit lazily on first touch.  Admission gates on COMMITTED bytes against the {@code max_bytes} ceiling: a
 * query is charged for the pages it actually touches (rounded to whole pages, tracked as it fills), so many
 * small queries run concurrently until their committed pages approach the ceiling, while a few large queries
 * reach it sooner.  {@code window_bytes} bounds only the largest single resident operation and the per-window
 * address reservation; it is deliberately NOT the concurrency divisor.  The window count is a high
 * address-space backstop: it only binds if concurrency exceeds {@code max_concurrent_windows}, which is set
 * well above {@code max_bytes / window_bytes}.
 *
 * <p>When admission cannot proceed (committed bytes at the ceiling, or no window slot free), a caller WAITS
 * instead of failing immediately or spinning.  A caller that cannot be admitted by its deadline (the query's
 * remaining read timeout) is rejected with {@link OverloadedException} so drivers back off.
 *
 * <h2>Anti-starvation aging</h2>
 * Each waiting query records the time of its FIRST admission failure.  Once that wait passes the aging
 * threshold ({@link DatabaseDescriptor#getAggregationScratchAgingThreshold}) the pool serves the OLDEST aged
 * waiter first as RAM (or a window slot) frees, and admits no newer query ahead of it.  The threshold is an
 * ABSOLUTE duration measured from the first failure.
 */
public final class ArenaScratchPool
{
    private static final Logger logger = LoggerFactory.getLogger(ArenaScratchPool.class);
    private static final int BLOCK_SIZE = 256 * 1024; // 256 KiB placement granularity (row bump unit)

    // ---- Native reservation via mmap (built ONCE, reused; never per request) ----
    // The pool reserves its whole address range with one anonymous mmap.  Reservation is free: the
    // kernel commits a page only on first touch (demand paging), so a query that writes 20 MiB commits
    // ~20 MiB even though the reservation may be gigabytes.  This replaces Arena.allocate, whose zeroing
    // touched every page and so committed the whole budget at startup.  macOS commits the same
    // MAP_ANON region lazily too, so the mechanism holds on the dev box.
    private static final Linker NATIVE_LINKER = Linker.nativeLinker();

    // mmap protection and flags.
    private static final int PROT_READ = 0x1;
    private static final int PROT_WRITE = 0x2;
    private static final int MAP_PRIVATE = 0x02;
    // MAP_ANONYMOUS differs by platform: Linux uses 0x20, macOS (darwin) uses 0x1000.
    private static final int MAP_ANONYMOUS = mapAnonymousFlag();
    // MAP_NORESERVE: reserve address space with no swap/commit accounting, so a large sparse reservation
    // costs virtual address space only.  Linux uses 0x4000, macOS (darwin) uses 0x40.
    private static final int MAP_NORESERVE = mapNoReserveFlag();
    // mmap returns MAP_FAILED, (void *) -1, on error.
    private static final long MAP_FAILED = -1L;
    // Anonymous mappings take no file descriptor and no offset.
    private static final int NO_FD = -1;
    private static final long NO_OFFSET = 0L;
    // madvise advice to decommit an idle window: drop its committed pages but keep the reservation.
    // Linux MADV_DONTNEED (4) refaults as zero; macOS MADV_FREE (5) reclaims lazily.  Either is safe
    // because a released window is already zeroed over its touched extents before it goes free.
    private static final int MADV_ADVICE = madviseDecommitAdvice();

    // errno capture, so a failed mmap reports the OS error code rather than a bare failure.
    private static final StructLayout CAPTURED_STATE_LAYOUT = Linker.Option.captureStateLayout();
    private static final VarHandle ERRNO_HANDLE =
        CAPTURED_STATE_LAYOUT.varHandle(MemoryLayout.PathElement.groupElement("errno"));

    // void *mmap(void *addr, size_t length, int prot, int flags, int fd, off_t offset).  The capture
    // option prepends a leading MemorySegment (the errno slot) to the handle's parameter list.
    private static final MethodHandle MMAP_HANDLE = NATIVE_LINKER.downcallHandle(
        NATIVE_LINKER.defaultLookup().find("mmap").orElseThrow(() -> new IllegalStateException("mmap not found")),
        FunctionDescriptor.of(ValueLayout.ADDRESS,    // returns void*
                              ValueLayout.ADDRESS,    // void *addr
                              ValueLayout.JAVA_LONG,  // size_t length
                              ValueLayout.JAVA_INT,   // int prot
                              ValueLayout.JAVA_INT,   // int flags
                              ValueLayout.JAVA_INT,   // int fd
                              ValueLayout.JAVA_LONG), // off_t offset
        Linker.Option.captureCallState("errno"));

    // int munmap(void *addr, size_t length).  Runs only through the reservation's lifetime-arena
    // cleanup, which never fires on the hot path because that arena is never closed.
    private static final MethodHandle MUNMAP_HANDLE = NATIVE_LINKER.downcallHandle(
        NATIVE_LINKER.defaultLookup().find("munmap").orElseThrow(() -> new IllegalStateException("munmap not found")),
        FunctionDescriptor.of(ValueLayout.JAVA_INT,   // returns int
                              ValueLayout.ADDRESS,    // void *addr
                              ValueLayout.JAVA_LONG));// size_t length

    // int madvise(void *addr, size_t length, int advice).  Used to decommit an idle window's pages.
    private static final MethodHandle MADVISE_HANDLE = NATIVE_LINKER.downcallHandle(
        NATIVE_LINKER.defaultLookup().find("madvise").orElseThrow(() -> new IllegalStateException("madvise not found")),
        FunctionDescriptor.of(ValueLayout.JAVA_INT,   // returns int
                              ValueLayout.ADDRESS,    // void *addr
                              ValueLayout.JAVA_LONG,  // size_t length
                              ValueLayout.JAVA_INT)); // int advice

    // int mincore(void *addr, size_t length, char *vec).  Reports which pages of a range are resident
    // (committed) in RAM.  Used ONLY by the test hook committedBytes() to prove lazy first-touch
    // commit: a small query touches a few pages, not the whole reserved window.
    private static final MethodHandle MINCORE_HANDLE = NATIVE_LINKER.downcallHandle(
        NATIVE_LINKER.defaultLookup().find("mincore").orElseThrow(() -> new IllegalStateException("mincore not found")),
        FunctionDescriptor.of(ValueLayout.JAVA_INT,   // returns int
                              ValueLayout.ADDRESS,    // void *addr
                              ValueLayout.JAVA_LONG,  // size_t length
                              ValueLayout.ADDRESS));  // char *vec

    // int getpagesize(void).  The OS page size, so the mincore vector is sized in pages.
    private static final MethodHandle GETPAGESIZE_HANDLE = NATIVE_LINKER.downcallHandle(
        NATIVE_LINKER.defaultLookup().find("getpagesize").orElseThrow(() -> new IllegalStateException("getpagesize not found")),
        FunctionDescriptor.of(ValueLayout.JAVA_INT));

    private static long pageSize()
    {
        try
        {
            return (int) GETPAGESIZE_HANDLE.invokeExact();
        }
        catch (Throwable t)
        {
            throw new IllegalStateException("getpagesize downcall failed", t);
        }
    }

    private static int mapAnonymousFlag()
    {
        return FBUtilities.isLinux ? 0x20 : 0x1000;
    }

    private static int mapNoReserveFlag()
    {
        return FBUtilities.isLinux ? 0x4000 : 0x40;
    }

    // OS page size, resolved once.  The committed-bytes charge rounds touched extents up to whole pages,
    // matching first-touch commit granularity.
    private static final long PAGE_SIZE = pageSize();

    private static long roundUpToPage(long bytes)
    {
        if (bytes <= 0)
            return 0;
        return ((bytes + PAGE_SIZE - 1) / PAGE_SIZE) * PAGE_SIZE;
    }

    private static int madviseDecommitAdvice()
    {
        // macOS has no MADV_DONTNEED with drop semantics; MADV_FREE (5) is the reclaim advice.  Linux
        // MADV_DONTNEED (4) drops the pages and refaults as zero.
        return FBUtilities.isLinux ? 4 : 5;
    }

    // Set true at the end of the constructor.  Read by isInitialized() so an observer (the CEP guardrail
    // metrics gauges) can tell whether the pool exists WITHOUT touching Holder.INSTANCE, which would force
    // construction as a side effect of a metrics scrape.
    private static volatile boolean initialized = false;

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

    // Hard cap on the startup address-space reservation, so a large window_bytes times a high
    // max_concurrent_windows can never ask the OS for an absurd mapping.  64 GiB of MAP_NORESERVE virtual
    // address space is free RAM-wise (nothing is committed until a page is touched) but keeps the mapping
    // sane.  This is only a safety backstop: the default 256 windows of 64 MiB reserve 16 GiB, well under
    // it, so the window count is set by max_concurrent_windows, not clamped here.
    private static final long MAX_RESERVATION_BYTES = 64L * 1024 * 1024 * 1024;

    // Hard ceiling on a single window.  The off-heap sort index stores each row pointer as a 4-byte value,
    // so a window can address at most 4 GiB; a resident operation larger than this spills.
    private static final long MAX_WINDOW_BYTES = 4L * 1024 * 1024 * 1024;

    private final Arena arena;
    private final MemorySegment backingSegment;
    private final long windowBytes;
    private final int windowCount;
    private final long reservationBytes;   // total virtual address space reserved (windowCount * windowBytes)
    private final long committedCeiling;    // the RAM budget; admission gates committed bytes against this
    private final long idleTrimNanos;
    private final BitSet freeWindows;
    private final long[] freeSinceNanos;
    private final boolean[] trimmed;
    private final ReentrantLock lock;
    private final Condition capacityChanged;
    private final List<Waiter> waiters;
    // Live committed charge summed across all windows, and its high-water.  Written lock-free from the fill
    // path (charge grows) and decremented under the lock on release (charge returns).  Admission reads it.
    private final AtomicLong committedBytes;
    private final AtomicLong committedHighWater;
    // Sum of the per-query reservations of all admitted queries, guarded by {@link #lock}.  A query
    // reserves its whole per-query cap at admission, BEFORE it commits a byte, so the total reserved --
    // and therefore the most those queries can ever commit -- can never exceed the ceiling, however many
    // queries race.  This is the admission bound; committedBytes stays for observability.
    private long reservedBytes;
    private long overloadRejections;

    private ArenaScratchPool()
    {
        this.arena = Arena.ofShared(); // Lifetime scope only; never closed.  We do NOT allocate from it.
        // The committed-scratch ceiling defaults to a flat 1 GiB (see DEFAULT_MAX_BYTES).  An explicit
        // cassandra.cql.arena_aggregation.max_bytes overrides it verbatim.  This is the RAM budget:
        // admission gates COMMITTED bytes against it, NOT a count of windows.
        this.committedCeiling = DatabaseDescriptor.getCqlArenaAggregationMaxBytes(DEFAULT_MAX_BYTES);

        // Window size: round the configured value to a whole BLOCK_SIZE and clamp to [BLOCK_SIZE, ceiling]
        // so one window always fits the ceiling and placement granularity stays clean.  window_bytes bounds
        // the largest single resident operation; it is NOT the concurrency divisor.
        long configuredWindow = CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.getLong();
        long roundedWindow = ((Math.max(configuredWindow, BLOCK_SIZE) + BLOCK_SIZE - 1) / BLOCK_SIZE) * BLOCK_SIZE;
        long cappedWindow = Math.min(roundedWindow, Math.max(committedCeiling, BLOCK_SIZE));
        // The off-heap sort index stores each row's pointer as a 4-byte value, so a window can address at
        // most 4 GiB.  Clamp window_bytes to that hard ceiling; a larger resident operation spills.
        this.windowBytes = Math.min(cappedWindow, MAX_WINDOW_BYTES);

        // Concurrency backstop: reserve max_concurrent_windows windows of address space, clamped so the
        // startup reservation never exceeds MAX_RESERVATION_BYTES.  This is set high (default 256) so it
        // rarely binds; RAM is bounded by committedCeiling, reached first for any non-trivial workload.  The
        // window count is NOT committedCeiling / windowBytes: many small queries share the ceiling.
        int configuredWindows = CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.getInt();
        int reservationCap = (int) Math.max(1, MAX_RESERVATION_BYTES / windowBytes);
        this.windowCount = Math.max(1, Math.min(configuredWindows, reservationCap));
        this.reservationBytes = (long) windowCount * windowBytes;

        long trimSeconds = CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_IDLE_TRIM_SECONDS.getLong();
        this.idleTrimNanos = trimSeconds <= 0 ? 0 : TimeUnit.SECONDS.toNanos(trimSeconds);

        // Reserve the whole range with one anonymous MAP_NORESERVE mmap.  Pages commit lazily on first
        // touch, so this costs virtual address space, not RAM.  A fresh MAP_ANON region reads back as zero,
        // which preserves the prior all-zero-at-startup semantics without touching a single page here.
        this.backingSegment = reserveLazy(reservationBytes);
        this.freeWindows = new BitSet(windowCount);
        this.freeWindows.set(0, windowCount); // all windows start free
        this.freeSinceNanos = new long[windowCount];
        this.trimmed = new boolean[windowCount];
        this.lock = new ReentrantLock();
        this.capacityChanged = lock.newCondition();
        this.waiters = new ArrayList<>();
        this.committedBytes = new AtomicLong(0);
        this.committedHighWater = new AtomicLong(0);
        this.reservedBytes = 0;
        this.overloadRejections = 0;

        logger.info("ArenaScratchPool initialized: committed ceiling {} bytes, {} windows of {} bytes " +
                    "reserved ({} bytes address space, MAP_NORESERVE)",
                    committedCeiling, windowCount, windowBytes, reservationBytes);
        initialized = true;
    }

    public static ArenaScratchPool getInstance()
    {
        return Holder.INSTANCE;
    }

    /**
     * Whether the pool singleton has been constructed.  Reading this does NOT trigger construction, so an
     * observer (metrics) can decide to read live state only when a pool already exists.
     */
    public static boolean isInitialized()
    {
        return initialized;
    }

    /**
     * Reserve {@code size} bytes of address space with one anonymous {@code mmap} and wrap it as a
     * usable segment.  The kernel commits a page only when it is first written, so this reserves
     * cheaply and pays RAM only for the pages a query touches.  The segment binds to the pool's
     * lifetime {@link #arena}; if that arena ever closed it would {@code munmap} the reservation, but
     * it never closes, so the mapping lives for the whole process.
     */
    private MemorySegment reserveLazy(long size)
    {
        // The errno slot lives in the lifetime arena: it is tiny and this runs once at startup.
        MemorySegment errno = arena.allocate(CAPTURED_STATE_LAYOUT);
        MemorySegment addr;
        try
        {
            addr = (MemorySegment) MMAP_HANDLE.invokeExact(errno,
                                                           MemorySegment.NULL,
                                                           size,
                                                           PROT_READ | PROT_WRITE,
                                                           MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
                                                           NO_FD,
                                                           NO_OFFSET);
        }
        catch (Throwable t)
        {
            throw new IllegalStateException("mmap downcall failed reserving " + size + " bytes", t);
        }

        if (addr.address() == MAP_FAILED)
        {
            int code = (int) ERRNO_HANDLE.get(errno, 0L);
            throw new IllegalStateException("mmap failed reserving " + size + " bytes (errno=" + code + ')');
        }

        // reinterpret gives the raw address a length and a scope.  Binding to the lifetime arena means
        // the mapping is released only if that arena closes, which never happens on the hot path.
        return addr.reinterpret(size, arena, seg -> unmap(seg, size));
    }

    /**
     * Return a reservation to the OS.  Wired as the lifetime arena's cleanup; it does not run on the
     * hot path because the arena is never closed.
     */
    private static void unmap(MemorySegment seg, long size)
    {
        try
        {
            int result = (int) MUNMAP_HANDLE.invokeExact(seg, size);
            if (result != 0)
                logger.warn("munmap of {} bytes returned {}", size, result);
        }
        catch (Throwable t)
        {
            logger.warn("munmap of {} bytes failed", size, t);
        }
    }

    /**
     * Decommit an idle window's pages with {@code madvise}.  Best effort: a failure is logged and the
     * window stays committed, which is harmless.  Caller holds {@link #lock}.
     */
    private void madviseDecommit(long windowOffset, long size)
    {
        try
        {
            MemorySegment addr = MemorySegment.ofAddress(backingSegment.address() + windowOffset);
            int result = (int) MADVISE_HANDLE.invokeExact(addr, size, MADV_ADVICE);
            if (result != 0)
                logger.debug("madvise decommit of {} bytes at {} returned {}", size, windowOffset, result);
        }
        catch (Throwable t)
        {
            logger.debug("madvise decommit of {} bytes at {} failed", size, windowOffset, t);
        }
    }

    // The committed-scratch ceiling default when neither the property nor cassandra.yaml sets one.  A flat
    // 1 GiB: the default runs mostly in containers, where 1 GiB is a sound budget, and an operator raises it
    // on a large node.  It is a RAM budget, not a heap fraction.  This scratch is off-heap and trades against
    // the chunk cache, so a heap proxy would be the wrong scale; the earlier maxMemory/10 clamped to 256 MiB
    // was stale, and its 256 MiB cap pinned concurrency to 4 (256 MiB / a 64 MiB window).
    private static final long DEFAULT_MAX_BYTES = 1024L * 1024 * 1024;

    /**
     * Acquire scratch for one query, waiting up to the given deadline for a free window.  Returns a
     * {@link QueryScratch} that owns one {@link ScratchSpace} the size of {@code window_bytes}.  Uses the
     * default {@link SpillHandler}, which throws on overflow.
     *
     * @param maxQueryBytes per-query payload cap; the physical window is always {@code window_bytes}, and
     *                      this caps how much of it a query may fill (rounded up to a whole 256 KiB block)
     * @param deadlineNanos wait no later than this instant on the {@link MonotonicClock.Global#preciseTime}
     *                      timeline (typically the query's read-timeout deadline)
     * @return query-scratch handle
     * @throws ArenaCapacityException if the query's per-query reservation could never fit the ceiling
     *                                (a misconfigured {@code max_bytes} < {@code max_query_bytes})
     * @throws OverloadedException    if the ceiling cannot reserve the query before the deadline
     */
    public QueryScratch acquire(long maxQueryBytes, long deadlineNanos) throws ArenaCapacityException, OverloadedException
    {
        return new QueryScratch(maxQueryBytes, deadlineNanos, SpillHandler.THROW);
    }

    /**
     * Acquire scratch with the default deadline (now plus the read RPC timeout).  Kept for callers and
     * tests that do not carry a per-query deadline.
     */
    public QueryScratch acquire(long maxQueryBytes) throws ArenaCapacityException, OverloadedException
    {
        long deadlineNanos = MonotonicClock.Global.preciseTime.now()
                             + DatabaseDescriptor.getReadRpcTimeout(TimeUnit.NANOSECONDS);
        return new QueryScratch(maxQueryBytes, deadlineNanos, SpillHandler.THROW);
    }

    private long agingThresholdNanos()
    {
        return DatabaseDescriptor.getAggregationScratchAgingThreshold(TimeUnit.NANOSECONDS);
    }

    /** The number of free windows.  Caller must hold {@link #lock}. */
    private int freeWindowCount()
    {
        return freeWindows.cardinality();
    }

    /**
     * True when the committed-scratch ceiling can admit a query reserving {@code reservation} bytes right
     * now.  Admission RESERVES the query's whole per-query cap up front, before it commits a byte, and only
     * admits when the running reservation total plus this reservation still fits the ceiling.  Because the
     * bound is on reservations, not on the current committed total, the sum of all admitted reservations --
     * and therefore the most those queries can ever commit -- can never exceed the ceiling, however many
     * queries race.  This closes the old optimistic-gate hole, where several queries each passed a
     * {@code committed < ceiling} check while committed was still low, then all filled and overshot by
     * (number of concurrently admitted queries x per-query cap).  Caller holds {@link #lock}.
     */
    private boolean reservationAvailable(long reservation)
    {
        return reservedBytes + reservation <= committedCeiling;
    }

    /**
     * The reservation a query with the given per-query byte cap holds against the ceiling: the requested
     * cap rounded up to a whole {@code BLOCK_SIZE} block (the fill path's payload placement granularity)
     * and clamped to the physical {@code window_bytes} (a query can never use more than one window).  This
     * is exactly the {@code perQueryCapBytes} the fill path enforces as the payload limit, so the reserved
     * bytes bound the committed payload bytes.
     */
    private long perQueryReservation(long maxQueryBytes)
    {
        long rounded = ((Math.max(maxQueryBytes, 1L) + BLOCK_SIZE - 1) / BLOCK_SIZE) * BLOCK_SIZE;
        return Math.min(rounded, windowBytes);
    }

    /**
     * Fail fast when a single query's own reservation could never fit the whole ceiling.  Such a query can
     * never be admitted, so it must be rejected at acquire with a clear error naming both values rather
     * than blocking uselessly until its deadline.  In normal config a reservation clamps to
     * {@code window_bytes}, which always fits the ceiling; this only arises for a misconfigured ceiling
     * smaller than a single block ({@code max_bytes} < {@code max_query_bytes}).
     */
    @VisibleForTesting
    static void checkReservationFitsCeiling(long reservation, long ceiling) throws ArenaCapacityException
    {
        if (reservation > ceiling)
        {
            CepGuardrailMetrics.instance.arenaCeilingRejected();
            throw new ArenaCapacityException(String.format(
                "Arena aggregation per-query reservation of %d bytes exceeds the committed ceiling of %d " +
                "bytes; the query can never be admitted. Raise cassandra.cql.arena_aggregation.max_bytes " +
                "or lower the per-query cap.", reservation, ceiling));
        }
    }

    /** Return a query's reservation on release and wake waiters.  Takes {@link #lock}. */
    private void releaseReservation(long reservation)
    {
        if (reservation == 0)
            return;
        lock.lock();
        try
        {
            reservedBytes -= reservation;
            // Freed reservation may admit a waiter, oldest aged first.
            capacityChanged.signalAll();
        }
        finally
        {
            lock.unlock();
        }
    }

    /** Charge a delta of freshly committed bytes and advance the high-water.  Called lock-free from fill. */
    private void chargeCommitted(long delta)
    {
        if (delta == 0)
            return;
        long total = committedBytes.addAndGet(delta);
        long prev;
        while (total > (prev = committedHighWater.get()) && !committedHighWater.compareAndSet(prev, total))
        {
            // retry until the high-water reflects at least this total
        }
    }

    /** Return committed bytes on release.  Caller holds {@link #lock} and signals waiters afterwards. */
    private void releaseCommitted(long charge)
    {
        if (charge != 0)
            committedBytes.addAndGet(-charge);
    }

    /**
     * The oldest waiter whose wait has passed the aging threshold, or null if none has.  Caller must
     * hold {@link #lock}.  While an aged waiter exists, only that waiter may be admitted; this reserves a
     * freed window for it and blocks newer admissions until it runs.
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

    private long windowOffset(int slot)
    {
        return (long) slot * windowBytes;
    }

    /**
     * Take the lowest-indexed free window and mark it occupied.  Caller must hold {@link #lock} and must
     * have checked {@link #freeWindowCount} first.
     *
     * @return the taken window slot index
     */
    private int takeWindow()
    {
        int slot = freeWindows.nextSetBit(0);
        freeWindows.clear(slot);
        trimmed[slot] = false;
        // Taking a window commits nothing: the charge accrues as the query touches pages (chargeCommitted).
        return slot;
    }

    /**
     * Decommit any free window idle longer than the trim interval.  Caller must hold {@link #lock}.  A
     * trimmed window keeps its reservation; its pages return to the OS and refault on next use.
     */
    private void trimIdleWindows(long now)
    {
        if (idleTrimNanos <= 0)
            return;

        for (int slot = freeWindows.nextSetBit(0); slot >= 0; slot = freeWindows.nextSetBit(slot + 1))
        {
            if (!trimmed[slot] && now - freeSinceNanos[slot] >= idleTrimNanos)
            {
                madviseDecommit(windowOffset(slot), windowBytes);
                trimmed[slot] = true;
            }
        }
    }

    /**
     * Run the idle-window trim as if the clock were at {@code now}.  Test-only hook so a test can drive
     * the real time-gated {@link #trimIdleWindows} deterministically, passing a {@code now} past the idle
     * threshold, instead of waiting out the idle interval in real time.
     */
    @VisibleForTesting
    void runIdleTrimForTest(long now)
    {
        lock.lock();
        try
        {
            trimIdleWindows(now);
        }
        finally
        {
            lock.unlock();
        }
    }

    /**
     * Acquire one free window, blocking until one is free (and admission is allowed) or the deadline
     * passes.  Caller does NOT hold the lock.
     */
    private int acquireWindow(long deadlineNanos, long reservation) throws OverloadedException
    {
        lock.lock();
        try
        {
            long now = MonotonicClock.Global.preciseTime.now();
            trimIdleWindows(now);

            // Fast path: the ceiling can hold this reservation, a window slot is free, and no aged waiter
            // is reserved.  Reserve BEFORE granting the window so the bound holds no matter who races.
            if (reservationAvailable(reservation) && freeWindowCount() >= 1 && oldestAgedWaiter(now) == null)
            {
                reservedBytes += reservation;
                return takeWindow();
            }

            // Cannot admit right now: join the waiter set and block, anchoring aging at this first failure.
            Waiter me = new Waiter(now);
            waiters.add(me);
            try
            {
                while (true)
                {
                    now = MonotonicClock.Global.preciseTime.now();
                    Waiter aged = oldestAgedWaiter(now);
                    if (reservationAvailable(reservation) && freeWindowCount() >= 1 && (aged == null || aged == me))
                    {
                        reservedBytes += reservation;
                        int slot = takeWindow();
                        // Admitting me changes the admission picture: wake the rest to re-evaluate.
                        capacityChanged.signalAll();
                        return slot;
                    }

                    long remaining = deadlineNanos - now;
                    if (remaining <= 0)
                    {
                        overloadRejections++;
                        CepGuardrailMetrics.instance.arenaCeilingRejected();
                        throw new OverloadedException(
                            String.format("Arena aggregation scratch admission timed out: the committed " +
                                          "ceiling could not reserve %d bytes within the read timeout " +
                                          "(%d reserved of %d ceiling, %d committed, %d of %d windows free)",
                                          reservation, reservedBytes, committedCeiling, committedBytes.get(),
                                          freeWindowCount(), windowCount));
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
     * The per-query owner of arena scratch.  It holds the per-query payload cap, the spill handler, and
     * the set of {@link ScratchSpace}s it has handed out.  Today a query owns exactly one space, but the
     * type allows more than one later.  AutoCloseable so every space it handed out is always released,
     * whether the operator closed it or not (cancel, timeout, and exception paths).
     *
     * <p>A query's scratch is single-thread-confined: the same thread acquires it, fills it, and closes it
     * (the whole {@code acquire} / fill / sort / materialize / close lifecycle runs synchronously on one
     * query-serving thread; the admission wait blocks that same thread up to the deadline).  Each
     * {@link ScratchSpace} enforces that with a confined {@link Arena}, so a stray cross-thread touch or
     * close faults instead of corrupting silently.
     *
     * <p>It also carries a cooperative cancellation flag.  {@link #cancel()} sets the flag; the operator
     * path may check {@link #isCancelled()} and stop.  Cancellation only sets the flag on the owning
     * thread; it does not close spaces from another thread.
     */
    public final class QueryScratch implements AutoCloseable
    {
        private final long maxQueryBytes;
        private final long perQueryCapBytes;
        private final SpillHandler spillHandler;
        private final List<ScratchSpace> spaces;
        private volatile boolean cancelled;
        private boolean closed;

        private QueryScratch(long maxQueryBytes, long deadlineNanos, SpillHandler spillHandler)
            throws ArenaCapacityException, OverloadedException
        {
            this.maxQueryBytes = maxQueryBytes;
            // The physical window is fixed; the per-query cap is the logical ceiling on how much of it a
            // query may fill.  This is also the query's admission reservation against the ceiling: round up
            // to a whole block (so a tiny cap still allows one block) and clamp to the physical window.
            this.perQueryCapBytes = perQueryReservation(maxQueryBytes);
            // Fail fast on a reservation that could never fit the ceiling, instead of blocking to the
            // deadline for RAM that will never free.
            checkReservationFitsCeiling(perQueryCapBytes, committedCeiling);
            this.spillHandler = spillHandler;
            this.spaces = new ArrayList<>(1);
            this.cancelled = false;
            this.closed = false;

            // Reserve the per-query cap and take a window atomically; may wait for a holder to release.
            int slot = acquireWindow(deadlineNanos, perQueryCapBytes);
            this.spaces.add(new ScratchSpace(slot));
        }

        /**
         * The single space this query owns today.  A later step may hand out more than one.
         */
        public ScratchSpace space()
        {
            return spaces.get(0);
        }

        /**
         * The per-query byte cap the query asked for (un-rounded).
         */
        long maxQueryBytes()
        {
            return maxQueryBytes;
        }

        /**
         * The logical per-query payload ceiling: the requested cap rounded up to a whole block and clamped
         * to the physical window.  {@link ArenaRowBuffer} treats this as the max_query_bytes limit.
         */
        long perQueryCapBytes()
        {
            return perQueryCapBytes;
        }

        /**
         * The spill handler invoked when one of this query's spaces would overflow its budget.
         */
        SpillHandler spillHandler()
        {
            return spillHandler;
        }

        /**
         * True once {@link #cancel()} has run.  The operator path may check this and stop early.
         */
        public boolean isCancelled()
        {
            return cancelled;
        }

        /**
         * Set the cooperative cancellation flag.  Does not close any space; a caller still closes the
         * query scratch to release the window.
         */
        public void cancel()
        {
            cancelled = true;
        }

        /**
         * Close every space this query handed out, releasing its window.  Safe and idempotent: a second
         * call is a no-op.  MUST be called on every path (success, cancel, timeout, exception).
         */
        @Override
        public void close()
        {
            if (closed)
                return;

            closed = true;
            for (ScratchSpace space : spaces)
                space.close();
            // Return the admission reservation last, once every window is back, and wake waiters.
            releaseReservation(perQueryCapBytes);
        }
    }

    /**
     * The allocation unit handed out by a {@link QueryScratch}.
     * Owns ONE window: a single contiguous run of the reservation.  A logical offset {@code k} maps
     * straight to reservation offset {@code windowOffset + k}, so a slice at any offset is real
     * contiguous memory and no read can straddle.  AutoCloseable so the window is always released.
     */
    public final class ScratchSpace implements AutoCloseable
    {
        private final int slot;
        private final long windowOffset;
        private final long capacityBytes;
        // Per-acquire confined scope over the window.  It binds every access to this window -- fills,
        // reads, and the zeroing on release -- to the acquiring (possibly virtual) thread, so a stray
        // cross-thread touch faults at the boundary (WrongThreadException) instead of corrupting silently.
        // It allocates nothing and makes no syscall: it is a thin scope wrapper over a slice of the shared
        // reservation, and its reinterpret cleanup is null, so it owns no native memory.  It is therefore
        // NOT closed explicitly (closing a confined Arena must run on its owner thread, and there is
        // nothing native to release); the scope is reclaimed with this space.  Its role is to ENFORCE the
        // single-thread contract on access, not to hold a resource.
        private final Arena confinement;
        private final MemorySegment window;
        // Two touched extents, so release zeroes only what was written and keeps lazy commit intact.  Zero
        // [0, payloadHighWater) and [indexLowWater, capacity).  Direction is set explicitly by the writer,
        // never inferred from a midpoint: payload writes advance payloadHighWater (grows up from 0), sort
        // index writes lower indexLowWater (grows down from the top).
        //
        // These fields are plain (not volatile): a ScratchSpace is confined to a single thread for its whole
        // lifetime.  One thread acquires it, fills it, sorts, and closes it (see the QueryScratch contract),
        // so the close reads the same thread's latest values with no cross-thread publication needed.  The
        // window's own confined Arena enforces that confinement: a touch from another thread faults rather
        // than racing these fields.
        private long payloadHighWater;
        private long indexLowWater;
        // Coarse committed charge already reported to the pool for this window (touched extents rounded to
        // whole pages).  Grows as the query fills; returned in full on release.
        private long chargedBytes;
        private boolean released;

        private ScratchSpace(int slot)
        {
            this.slot = slot;
            this.windowOffset = windowOffset(slot);
            this.capacityBytes = windowBytes;
            this.payloadHighWater = 0;
            this.indexLowWater = capacityBytes;
            this.chargedBytes = 0;
            this.released = false;
            this.confinement = Arena.ofConfined();
            long base = backingSegment.address() + windowOffset;
            this.window = MemorySegment.ofAddress(base).reinterpret(capacityBytes, confinement, null);
        }

        /**
         * The total addressable size of this space, in bytes (the physical window size).
         */
        public long capacity()
        {
            return capacityBytes;
        }

        /**
         * The placement granularity, in bytes.  {@link ArenaRowBuffer} bumps a row that would cross this
         * boundary to the next boundary, so a row's record stays contiguous and cache-friendly.
         */
        public int blockSize()
        {
            return BLOCK_SIZE;
        }

        /**
         * Get a slice of this window at {@code offset}.  The window is contiguous, so any in-bounds range
         * is valid; there is no straddle restriction.  The whole slice is marked touched.
         */
        public MemorySegment slice(long offset, long size)
        {
            checkBounds(offset, size);
            markPayload(offset, size);
            return window.asSlice(offset, size);
        }

        /**
         * Read a native, unaligned 4-byte int at {@code offset}.  Used on the hot sort-compare path for
         * per-column length prefixes, where a {@link #slice} would allocate.
         */
        public int getInt(long offset)
        {
            checkBounds(offset, Integer.BYTES);
            return window.get(ValueLayout.JAVA_INT_UNALIGNED, offset);
        }

        /**
         * Read a native, unaligned 8-byte long at {@code offset}.  Used by the off-heap sort index for
         * the inlined key prefix.
         */
        public long getLong(long offset)
        {
            checkBounds(offset, Long.BYTES);
            return window.get(ValueLayout.JAVA_LONG_UNALIGNED, offset);
        }

        /**
         * Write a native, unaligned 4-byte int at {@code offset}.  Used by the off-heap sort index for
         * the row pointer.
         */
        public void setInt(long offset, int value)
        {
            checkBounds(offset, Integer.BYTES);
            markIndex(offset);
            window.set(ValueLayout.JAVA_INT_UNALIGNED, offset, value);
        }

        /**
         * Write a native, unaligned 8-byte long at {@code offset}.  Used by the off-heap sort index for
         * the inlined key prefix.
         */
        public void setLong(long offset, long value)
        {
            checkBounds(offset, Long.BYTES);
            markIndex(offset);
            window.set(ValueLayout.JAVA_LONG_UNALIGNED, offset, value);
        }

        /**
         * Copy {@code size} bytes at {@code offset} into {@code dst} at {@code dstOffset}.  Read-only, so
         * it does not mark the range touched.
         */
        public void copyTo(long offset, int size, byte[] dst, int dstOffset)
        {
            checkBounds(offset, size);
            MemorySegment.copy(window, ValueLayout.JAVA_BYTE, offset, dst, dstOffset, size);
        }

        private void checkBounds(long offset, long size)
        {
            if (released)
                throw new IllegalStateException("Scratch space already released");
            // Compare as offset > capacityBytes - size rather than offset + size > capacityBytes: once
            // both are non-negative, capacityBytes - size cannot overflow, but offset + size could wrap
            // past Long.MAX_VALUE and pass a naive check.
            if (offset < 0 || size < 0 || offset > capacityBytes - size)
                throw new IllegalArgumentException(
                    String.format("Slice [%d, %d) exceeds window capacity %d", offset, offset + size, capacityBytes));
        }

        /**
         * Record a payload write so release zeroes it.  Payload grows up from 0, so a write extends the
         * payload high-water to its end.  The writer knows this is payload (it comes through slice), so
         * direction is explicit, never inferred from a midpoint.
         */
        private void markPayload(long offset, long size)
        {
            long end = offset + size;
            if (end > payloadHighWater)
                payloadHighWater = end;
            recharge();
        }

        /**
         * Record a sort-index write so release zeroes it.  The index grows down from the top, so a write
         * lowers the index low-water to its start.  The writer knows this is index (it comes through
         * setInt/setLong), so direction is explicit, never inferred from a midpoint.
         */
        private void markIndex(long offset)
        {
            if (offset < indexLowWater)
                indexLowWater = offset;
            recharge();
        }

        /**
         * Recompute this window's coarse committed charge from its two touched extents (payload up from 0,
         * sort index down from the top), rounded to whole pages, and report any INCREASE to the pool.
         * Cheap: integer math, and it touches the shared counter only when the charge crosses a page
         * boundary.
         */
        private void recharge()
        {
            long newCharge = roundUpToPage(payloadHighWater) + roundUpToPage(capacityBytes - indexLowWater);
            if (newCharge > chargedBytes)
            {
                chargeCommitted(newCharge - chargedBytes);
                chargedBytes = newCharge;
            }
        }

        /**
         * Release the window back to the pool.  Zeroes only the touched extents first, so no residual
         * data can leak to the next tenant and untouched pages stay uncommitted.  MUST be called on every
         * path (success and exception).
         *
         * <p>The zeroing runs OFF the pool lock.  The window stays owned by this space until the locked
         * section sets its free bit; {@link #acquireWindow} only hands out free bits, so no other space
         * can observe the window while this thread zeroes it.  Zeroing before the free bit is set
         * preserves the invariant that a space never reads a prior tenant's bytes.
         *
         * <p>A scratch space is single-thread-confined: one thread acquires it, fills it, and closes it
         * (see {@link QueryScratch}).  Zeroing therefore goes through the confined {@link #window}, so a
         * stray cross-thread close of a filled space faults (WrongThreadException) rather than corrupting
         * silently.  The confined scope owns no native memory (its reinterpret cleanup is null), so it is
         * not closed here; it is reclaimed with this space.
         */
        @Override
        public void close()
        {
            if (released)
                return;

            // Guard against a double close before any work; a space is closed by its single owner.
            released = true;

            // Zero the two touched extents while the window is still privately owned (its free bit is
            // clear).  Only touched pages are zeroed, so the untouched middle gap stays uncommitted.  This
            // goes through the confined window, so it runs on the acquiring thread by construction.
            if (payloadHighWater > 0)
                window.asSlice(0, payloadHighWater).fill((byte) 0);
            if (indexLowWater < capacityBytes)
                window.asSlice(indexLowWater, capacityBytes - indexLowWater).fill((byte) 0);

            // Debug-only superset check.  The two extents above are meant to cover EVERY write.  A write
            // that bypasses the tracked API (a raw window write) would fall outside them and survive as
            // non-zero.  When enabled, scan the whole window and fail if any byte is still non-zero, so a
            // future leak surfaces in tests instead of silently returning a prior tenant's rows.
            if (CassandraRelevantProperties.CASSANDRA_CQL_ARENA_DEBUG_VERIFY_ZEROING.getBoolean())
                verifyFullyZeroed();

            lock.lock();
            try
            {
                // Only now, after zeroing, publish the window as free and return its committed charge.
                freeWindows.set(slot);
                freeSinceNanos[slot] = MonotonicClock.Global.preciseTime.now();
                trimmed[slot] = false;
                releaseCommitted(chargedBytes);
                chargedBytes = 0;
                // Freed RAM (and the freed window slot) may admit a waiter, oldest aged first.
                capacityChanged.signalAll();
            }
            finally
            {
                lock.unlock();
            }
        }

        /**
         * Debug-only: scan the whole window and fail if any byte is non-zero.  Called from
         * {@link #close()} after the two touched extents are zeroed, so a pass proves the zeroed extents
         * covered every write.  Reading untouched pages first-touches them, which commits RAM, so this is
         * for tests only, never production.
         */
        private void verifyFullyZeroed()
        {
            long off = 0;
            for (; off + Long.BYTES <= capacityBytes; off += Long.BYTES)
            {
                long v = window.get(ValueLayout.JAVA_LONG_UNALIGNED, off);
                if (v != 0L)
                    throw new AssertionError(String.format(
                        "Arena window not fully zeroed on release at offset %d (0x%016x); a write escaped "
                        + "the tracked extents [0, %d) and [%d, %d)", off, v, payloadHighWater, indexLowWater,
                        capacityBytes));
            }
            for (; off < capacityBytes; off++)
            {
                byte b = window.get(ValueLayout.JAVA_BYTE, off);
                if (b != 0)
                    throw new AssertionError(String.format(
                        "Arena window not fully zeroed on release at tail offset %d (0x%02x)", off, b));
            }
        }

        /**
         * The number of bytes of this window RESIDENT in RAM, rounded to whole pages.  Test-only hook
         * that proves lazy first-touch commit: a small query touches a few pages, so this stays far
         * below {@link #capacity()} even though the whole window is reserved.  Returns {@code -1} if the
         * platform rejects {@code mincore}.
         */
        long committedBytes()
        {
            long pageCount = (capacityBytes + PAGE_SIZE - 1) / PAGE_SIZE;
            try (Arena scratch = Arena.ofConfined())
            {
                MemorySegment vec = scratch.allocate(pageCount);
                MemorySegment base = MemorySegment.ofAddress(backingSegment.address() + windowOffset);
                int rc = (int) MINCORE_HANDLE.invokeExact(base, capacityBytes, vec);
                if (rc != 0)
                    return -1;

                long resident = 0;
                for (long i = 0; i < pageCount; i++)
                {
                    // Bit 0 of each vector byte is set when the page is resident.
                    if ((vec.get(ValueLayout.JAVA_BYTE, i) & 0x1) != 0)
                        resident++;
                }
                return resident * PAGE_SIZE;
            }
            catch (Throwable t)
            {
                throw new IllegalStateException("mincore downcall failed", t);
            }
        }
    }

    /**
     * A pending window request that has failed admission at least once.  Its first-failure time anchors
     * the aging clock.
     */
    private static final class Waiter
    {
        final long firstFailureNanos;

        Waiter(long firstFailureNanos)
        {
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
            long committed = committedBytes.get();
            // Admission budgets against COMMITTED bytes, not window count.  totalBytes/leasedBytes/
            // freeBytes report the committed-scratch ceiling and its use, so existing callers that
            // read those fields see the RAM budget.  When the pool is idle, leasedBytes is 0 and
            // freeBytes equals totalBytes.
            return new PoolStats(committedCeiling, committed, committedCeiling - committed,
                                 committedHighWater.get(), waiters.size(), overloadRejections,
                                 windowBytes, windowCount, freeWindows.cardinality(),
                                 committed, committedCeiling, reservedBytes);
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
        public final long windowBytes;
        public final int windowCount;
        public final int freeWindows;
        public final long committedBytes;
        public final long committedCeiling;
        public final long reservedBytes;

        PoolStats(long totalBytes, long leasedBytes, long freeBytes, long leasedBytesHighWater,
                  int waiterCount, long overloadRejections, long windowBytes, int windowCount, int freeWindows,
                  long committedBytes, long committedCeiling, long reservedBytes)
        {
            this.totalBytes = totalBytes;
            this.leasedBytes = leasedBytes;
            this.freeBytes = freeBytes;
            this.leasedBytesHighWater = leasedBytesHighWater;
            this.waiterCount = waiterCount;
            this.overloadRejections = overloadRejections;
            this.windowBytes = windowBytes;
            this.windowCount = windowCount;
            this.freeWindows = freeWindows;
            this.committedBytes = committedBytes;
            this.committedCeiling = committedCeiling;
            this.reservedBytes = reservedBytes;
        }
    }
}
