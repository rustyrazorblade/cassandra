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

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.HdrHistogram.Histogram;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * A standalone burn test that isolates memtable write performance from disk and the commit log.
 *
 * <p>It writes about one billion single-row partitions into a {@link TrieMemtable}, in cycles.  Each cycle fills a
 * fresh memtable with a bounded number of rows, then mock-flushes it: the flush reclaims the memory without an
 * sstable.  With the arena allocator the flushed regions return to the node pool and the next cycle reuses them,
 * which is exactly the steady state on a running node.  The other allocators free and re-acquire their memory the
 * same way they do in production.
 *
 * <p><b>One JVM per allocation type.</b>  {@code AbstractAllocatorMemtable.MEMORY_POOL} and
 * {@code TrieMemtable.BUFFER_TYPE} are {@code static final}, resolved once at class load.  The type is set here,
 * before those classes load, from the {@code burn.allocationType} system property.  Run the class once per type in
 * its own JVM; do not try to change the type inside one process.
 *
 * <p><b>What it reports.</b>  Aggregate write throughput (rows per second, flush time excluded), the per-put
 * latency distribution from {@link Histogram} (mean and percentiles), and the peak resident set size (RSS) sampled
 * from {@code ps}.  Latency covers only the {@code memtable.put} call, so it measures the allocator and the memtable
 * write path, not the flush.
 *
 * <p><b>System properties.</b>
 * <ul>
 *   <li>{@code burn.allocationType} - one of {@code heap_buffers}, {@code offheap_buffers}, {@code offheap_objects},
 *       {@code offheap_arena}.  Required.</li>
 *   <li>{@code burn.writes} - total rows to write.  Default 1,000,000,000.</li>
 *   <li>{@code burn.valueSize} - value bytes per row.  Default 100.</li>
 *   <li>{@code burn.threads} - concurrent writer threads.  Default 4.</li>
 *   <li>{@code burn.memtableMiB} - memtable heap and off-heap budget in MiB.  Default 3072.</li>
 *   <li>{@code burn.cycleBytesMiB} - target bytes per fill cycle in MiB, kept well under the budget so no allocator
 *       ever crosses its clean threshold mid-cycle.  Default 1536.</li>
 * </ul>
 */
public class MemtableBurnTest
{
    private static final long NS_PER_SECOND = 1_000_000_000L;

    private TableMetadata metadata;
    private TableMetadataRef metadataRef;
    private Memtable.Owner owner;

    private volatile Memtable memtable;
    private final OpOrder writeOrder = new OpOrder();

    // One key space shared across threads and cycles; Int32 gives about 4.2 billion distinct keys.
    private final AtomicInteger nextKey = new AtomicInteger();

    public static void main(String[] args) throws Exception
    {
        String allocationType = System.getProperty("burn.allocationType");
        if (allocationType == null)
            throw new IllegalArgumentException("Set -Dburn.allocationType to one of heap_buffers, offheap_buffers, offheap_objects, offheap_arena");

        long totalWrites = Long.getLong("burn.writes", 1_000_000_000L);
        int valueSize = Integer.getInteger("burn.valueSize", 100);
        int threads = Integer.getInteger("burn.threads", 4);
        int memtableMiB = Integer.getInteger("burn.memtableMiB", 3072);
        int cycleBytesMiB = Integer.getInteger("burn.cycleBytesMiB", 1536);

        new MemtableBurnTest().run(allocationType, totalWrites, valueSize, threads, memtableMiB, cycleBytesMiB);

        // prepareServer() starts non-daemon Cassandra background threads (for example the periodic commit-log
        // syncer) that never stop on their own, so the JVM would hang after the run.  The result is printed, so
        // force a clean exit.
        System.exit(0);
    }

    private void run(String allocationType, long totalWrites, int valueSize, int threads, int memtableMiB, int cycleBytesMiB)
    throws Exception
    {
        setup(allocationType, memtableMiB);

        // Rows per cycle: keep each fill well under the budget so no allocator flushes mid-cycle.  The row cost is
        // the value plus a fixed estimate for the key, clustering, and cell overhead.
        long approxRowBytes = valueSize + 64L;
        long rowsPerCycle = Math.max(1, (cycleBytesMiB * 1024L * 1024L) / approxRowBytes);

        byte[] value = new byte[valueSize];

        System.out.printf("Burn test: type=%s writes=%,d valueSize=%d threads=%d memtable=%dMiB rowsPerCycle=%,d%n",
                           allocationType, totalWrites, valueSize, threads, memtableMiB, rowsPerCycle);

        RssSampler rss = new RssSampler();
        rss.start();

        Histogram merged = new Histogram(3); // up to ~1 hour per put at 3 significant digits
        AtomicLong written = new AtomicLong();
        long writeNanos = 0;
        int cycles = 0;

        long startWall = System.nanoTime();
        while (written.get() < totalWrites)
        {
            long remaining = totalWrites - written.get();
            long thisCycle = Math.min(rowsPerCycle, remaining);

            memtable = newMemtable();

            long cycleStart = System.nanoTime();
            Histogram cycleHisto = fillConcurrently(thisCycle, threads, value);
            writeNanos += System.nanoTime() - cycleStart;

            merged.add(cycleHisto);
            written.addAndGet(thisCycle);
            cycles++;

            mockFlush(memtable); // reclaim; with the arena the regions return to the pool for the next cycle

            if (cycles % 10 == 0 || written.get() >= totalWrites)
                System.out.printf("  progress: %,d / %,d rows (%.1f%%), %d cycles, peak RSS %,d MiB%n",
                                  written.get(), totalWrites, 100.0 * written.get() / totalWrites, cycles,
                                  rss.peakBytes() / (1024 * 1024));
        }
        long totalWall = System.nanoTime() - startWall;

        rss.stop();
        report(allocationType, written.get(), valueSize, threads, cycles, writeNanos, totalWall, merged, rss.peakBytes());
    }

    /** Run {@code count} writes across {@code threads} threads into the current memtable, return the merged latency histogram. */
    private Histogram fillConcurrently(long count, int threads, byte[] value) throws InterruptedException
    {
        Histogram[] perThread = new Histogram[threads];
        Thread[] workers = new Thread[threads];
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);

        long base = count / threads;
        long extra = count % threads;

        for (int t = 0; t < threads; t++)
        {
            final int idx = t;
            final long myCount = base + (t < extra ? 1 : 0);
            perThread[t] = new Histogram(3);
            workers[t] = new Thread(() -> {
                Histogram h = perThread[idx];
                ready.countDown();
                try
                {
                    go.await();
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (long i = 0; i < myCount; i++)
                {
                    int key = nextKey.getAndIncrement();
                    long t0 = System.nanoTime();
                    writeRow(key, value);
                    long elapsed = System.nanoTime() - t0;
                    h.recordValue(elapsed);
                }
            }, "burn-writer-" + t);
            workers[t].start();
        }

        ready.await();
        go.countDown();
        for (Thread w : workers)
            w.join();

        Histogram merged = new Histogram(3);
        for (Histogram h : perThread)
            merged.add(h);
        return merged;
    }

    private void writeRow(int key, byte[] value)
    {
        try (OpOrder.Group group = writeOrder.start())
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key);
            builder.row().add("v", ByteBuffer.wrap(value));
            memtable.put(builder.build(), UpdateTransaction.NO_OP, group, false);
        }
    }

    private Memtable newMemtable()
    {
        Memtable.Factory factory = TrieMemtable.factory(new HashMap<>());
        return factory.create(new AtomicReference<>(CommitLogPosition.NONE), metadataRef, owner);
    }

    /**
     * Run the switch-out then discard cycle that reclaims a memtable's memory without writing an sstable.  The
     * write barrier is mandatory: {@code discard()} asserts it was set.  With the arena this returns the regions
     * to the node pool; the other allocators free their memory.
     */
    private void mockFlush(Memtable mt)
    {
        OpOrder.Barrier barrier = writeOrder.newBarrier();
        barrier.issue();
        barrier.markBlocking();
        mt.switchOut(barrier, new AtomicReference<>(new Memtable.LastCommitLogPosition(CommitLogPosition.NONE)));
        barrier.await();
        mt.discard();
    }

    private void setup(String allocationType, int memtableMiB) throws Exception
    {
        ServerTestUtils.daemonInitialization();
        Field confField = DatabaseDescriptor.class.getDeclaredField("conf");
        confField.setAccessible(true);
        Config conf = (Config) confField.get(null);
        conf.memtable_allocation_type = Config.MemtableAllocationType.valueOf(allocationType);
        conf.memtable_heap_space = new DataStorageSpec.IntMebibytesBound(memtableMiB);
        conf.memtable_offheap_space = new DataStorageSpec.IntMebibytesBound(memtableMiB);
        conf.memtable_cleanup_threshold = 0.99f;

        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        CQLTester.prepareServer();

        metadata = TableMetadata.builder("burn", "t")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addRegularColumn("v", BytesType.instance)
                                .build();
        metadataRef = TableMetadataRef.forOfflineTools(metadata);
        owner = new BurnOwner();
    }

    private void report(String type, long writes, int valueSize, int threads, int cycles,
                        long writeNanos, long totalWall, Histogram h, long peakRssBytes)
    {
        double writeSeconds = writeNanos / (double) NS_PER_SECOND;
        double wallSeconds = totalWall / (double) NS_PER_SECOND;
        double throughput = writes / writeSeconds;

        System.out.println();
        System.out.println("==== MemtableBurnTest result ====");
        System.out.printf("allocationType     : %s%n", type);
        System.out.printf("writes             : %,d%n", writes);
        System.out.printf("valueSize (bytes)  : %d%n", valueSize);
        System.out.printf("threads            : %d%n", threads);
        System.out.printf("flush cycles       : %d%n", cycles);
        System.out.printf("write time (s)     : %.2f%n", writeSeconds);
        System.out.printf("wall time (s)      : %.2f  (includes flush and memtable construction)%n", wallSeconds);
        System.out.printf("throughput (rows/s): %,.0f%n", throughput);
        System.out.println("-- per-put latency (microseconds) --");
        System.out.printf("mean   : %.3f%n", h.getMean() / 1000.0);
        System.out.printf("p50    : %.3f%n", h.getValueAtPercentile(50.0) / 1000.0);
        System.out.printf("p95    : %.3f%n", h.getValueAtPercentile(95.0) / 1000.0);
        System.out.printf("p99    : %.3f%n", h.getValueAtPercentile(99.0) / 1000.0);
        System.out.printf("p99.9  : %.3f%n", h.getValueAtPercentile(99.9) / 1000.0);
        System.out.printf("p99.99 : %.3f%n", h.getValueAtPercentile(99.99) / 1000.0);
        System.out.printf("max    : %.3f%n", h.getMaxValue() / 1000.0);
        System.out.printf("peak RSS (MiB)     : %,d%n", peakRssBytes / (1024 * 1024));
        System.out.println("=================================");
    }

    /** Samples this process's resident set size from {@code ps} once a second and keeps the peak. */
    private static final class RssSampler
    {
        private final long pid = ProcessHandle.current().pid();
        private final AtomicLong peak = new AtomicLong();
        private volatile boolean running = true;
        private Thread thread;

        void start()
        {
            thread = new Thread(() -> {
                while (running)
                {
                    long rss = sampleRssBytes();
                    if (rss > peak.get())
                        peak.set(rss);
                    try
                    {
                        Thread.sleep(1000);
                    }
                    catch (InterruptedException e)
                    {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }, "rss-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        void stop()
        {
            running = false;
            if (thread != null)
                thread.interrupt();
        }

        long peakBytes()
        {
            return peak.get();
        }

        private long sampleRssBytes()
        {
            try
            {
                Process p = new ProcessBuilder("ps", "-o", "rss=", "-p", Long.toString(pid)).start();
                try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8)))
                {
                    String line = r.readLine();
                    p.waitFor();
                    if (line == null)
                        return 0;
                    return Long.parseLong(line.trim()) * 1024L; // ps reports RSS in KiB
                }
            }
            catch (Exception e)
            {
                return 0;
            }
        }
    }

    /** A memtable owner that never triggers a real flush; the burn test drives the flush cycle itself. */
    private static final class BurnOwner implements Memtable.Owner
    {
        public Future<CommitLogPosition> signalFlushRequired(Memtable memtable, ColumnFamilyStore.FlushReason reason)
        {
            return null;
        }

        public Memtable getCurrentMemtable()
        {
            return null;
        }

        public Iterable<Memtable> getIndexMemtables()
        {
            return Collections.emptyList();
        }

        public ShardBoundaries localRangeSplits(int shardCount)
        {
            return ShardBoundaries.NONE;
        }
    }
}
