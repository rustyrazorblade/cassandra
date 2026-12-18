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

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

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
 * Cross-implementation write benchmark for the memtable allocators, isolated from disk and the commit log.
 *
 * <p>It constructs a {@link TrieMemtable} off-cluster, writes single-row partitions into it, and mocks the flush
 * lifecycle so memory is reclaimed without an sstable.  It measures the write path each allocator backs:
 * {@code heap_buffers}, {@code offheap_buffers}, {@code offheap_objects}, and the new {@code offheap_arena}.
 *
 * <p><b>One JVM fork per allocation type.</b>  {@code AbstractAllocatorMemtable.MEMORY_POOL} and
 * {@code TrieMemtable.BUFFER_TYPE} are {@code static final}, resolved once at class load from
 * {@link DatabaseDescriptor#getMemtableAllocationType()}.  There is no per-instance override.  So the type is set
 * in {@link #setupTrial()} before those classes load, and JMH runs each {@code allocationType} parameter in its
 * own forks; a fork never mixes two types.
 *
 * <p><b>What is measured.</b>  {@link Mode#Throughput} gives puts per second; {@link Mode#SampleTime} gives the
 * per-put latency distribution (the percentiles a skeptical reader wants, not just a mean).  A fresh memtable is
 * built for each iteration and mock-flushed at teardown, so the arena's regions return to the pool and are
 * reused across iterations, exactly as at steady state on a node.
 */
@BenchmarkMode({ Mode.Throughput, Mode.SampleTime })
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 4, time = 2)
@Measurement(iterations = 6, time = 3)
@Fork(value = 2, jvmArgsAppend = { "-Xmx6G", "-Xms6G", "--enable-native-access=ALL-UNNAMED" })
@Threads(4)
@State(Scope.Benchmark)
public class MemtableAllocationBench
{
    @Param({ "heap_buffers", "offheap_buffers", "offheap_objects", "offheap_arena" })
    public String allocationType;

    @Param({ "64", "1024" })
    public int valueSize;

    /** Bounded, fixed memtable budget so every allocation type is compared on equal, generous headroom. */
    private static final int MEMTABLE_SPACE_MIB = 3072;

    private TableMetadata metadata;
    private TableMetadataRef metadataRef;
    private Memtable.Owner owner;
    private OpOrder writeOrder;
    private byte[] value;

    private final AtomicInteger keys = new AtomicInteger();
    private volatile Memtable memtable;

    @Setup(Level.Trial)
    public void setupTrial() throws Exception
    {
        // Select the allocation type BEFORE the memtable classes load, mirroring MemtableSizeTestBase.
        ServerTestUtils.daemonInitialization();
        Field confField = DatabaseDescriptor.class.getDeclaredField("conf");
        confField.setAccessible(true);
        Config conf = (Config) confField.get(null);
        conf.memtable_allocation_type = Config.MemtableAllocationType.valueOf(allocationType);
        conf.memtable_heap_space = new DataStorageSpec.IntMebibytesBound(MEMTABLE_SPACE_MIB);
        conf.memtable_offheap_space = new DataStorageSpec.IntMebibytesBound(MEMTABLE_SPACE_MIB);
        conf.memtable_cleanup_threshold = 0.99f; // do not let the pool trigger a flush mid-iteration

        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        CQLTester.prepareServer();

        metadata = TableMetadata.builder("bench", "t")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addRegularColumn("v", BytesType.instance)
                                .build();
        metadataRef = TableMetadataRef.forOfflineTools(metadata);
        owner = new BenchOwner();
        writeOrder = new OpOrder();
        value = new byte[valueSize];
    }

    @Setup(Level.Iteration)
    public void freshMemtable()
    {
        Memtable.Factory factory = TrieMemtable.factory(new HashMap<>());
        memtable = factory.create(new AtomicReference<>(CommitLogPosition.NONE), metadataRef, owner);
        keys.set(0);
    }

    @TearDown(Level.Iteration)
    public void reclaim()
    {
        mockFlush(memtable);
    }

    @Benchmark
    public long writeRow()
    {
        try (OpOrder.Group group = writeOrder.start())
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, keys.getAndIncrement());
            builder.row().add("v", ByteBuffer.wrap(value));
            return memtable.put(builder.build(), UpdateTransaction.NO_OP, group, false);
        }
    }

    /**
     * Run the switch-out then discard cycle that reclaims a memtable's memory without writing an sstable.  The
     * write barrier is mandatory: {@code discard()} asserts it was set.  This returns the arena's regions to the
     * node pool (and frees the other allocators' memory) so the next iteration starts clean.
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

    /** A memtable owner that never triggers a real flush; the bench drives the flush cycle itself. */
    private static final class BenchOwner implements Memtable.Owner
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
