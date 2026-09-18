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

package org.apache.cassandra.test.microbench.instance;

import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.UpdateBuilder;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * Memtable-level write benchmark.  It applies pre-built PartitionUpdates straight to the current memtable,
 * so it measures the memtable write path only.  It excludes CQL parsing, the coordinator, and the commit log.
 *
 * Two modes drive different code paths inside the memtable:
 *  - MERGE: the pool reuses a fixed set of partition keys.  After the first pass every put merges into an
 *    existing partition.  Memory stays flat, so the loop runs for the full measurement window.
 *  - INSERT: fresh partition keys.  The memtable grows, so we flush and re-fetch the memtable when the
 *    operation count passes a cap.  This isolates the insert branch.
 *
 * A large pool reproduces the memory-latency-bound random access of real Murmur3-hashed partition keys.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = { "-Xmx4G", "-Xms4G" })
@Threads(1)
@State(Scope.Benchmark)
public class TrieMemtableWriteBench extends CQLTester
{
    public enum Mode { MERGE, INSERT }

    @Param({ "MERGE", "INSERT" })
    Mode mode = Mode.MERGE;

    // Distinct partition keys pre-built into the pool.  Large enough to overflow CPU caches.
    @Param({ "1000000" })
    int poolSize = 1_000_000;

    // Regular columns added per row.  Drives per-cell clone and merge cost.
    @Param({ "1", "5" })
    int columns = 1;

    // Clustering rows put into each partition update.  This is the amortization axis.
    // Fixed per-put costs (key encode, updater alloc, lock) stay constant as this rises,
    // so per-row throughput shows how much batching rows into one put can gain.
    @Param({ "1", "10", "100" })
    int rowsPerPartition = 1;

    // Memtable implementation under test.
    @Param({ "trie", "skiplist" })
    String memtableClass = "trie";

    // Puts applied per @Benchmark invocation.  Amortizes JMH per-call overhead.
    static final int BATCH = 1000;

    // In INSERT mode, flush and reset the memtable once it holds this many partitions.
    static final int INSERT_RESET_AT = 4_000_000;

    String keyspace;
    String table;
    ColumnFamilyStore cfs;
    TableMetadata metadata;
    PartitionUpdate[] pool;

    long cursor;        // running index into the pool (MERGE) or the fresh-key counter (INSERT)
    long inserted;      // partitions inserted since the last reset (INSERT mode)

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        // Force the production-like memtable path before the server prepares.
        // TrieMemtable.BUFFER_TYPE and the memtable MEMORY_POOL are load-time statics that read the
        // allocation type once.  Set offheap_objects here so the trie structure lives off-heap, which is
        // the path this research targets.  daemonInitialization() loads the config; prepareServer()
        // registers and joins the node exactly once.  Do not also call setUpClass(); it joins again and
        // TCM rejects a second UnsafeJoin.
        ServerTestUtils.daemonInitialization();
        Config conf = DatabaseDescriptor.getRawConfig();
        conf.memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        CQLTester.prepareServer();
        DatabaseDescriptor.setAutoSnapshot(false);

        String memtableSetup = memtableClass.isEmpty() ? "" : String.format(" AND memtable = '%s'", memtableClass);
        keyspace = createKeyspace("CREATE KEYSPACE %s with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } and durable_writes = false");

        StringBuilder cols = new StringBuilder();
        for (int c = 0; c < columns; ++c)
            cols.append(", v").append(c).append(" bigint");
        table = createTable(keyspace,
                             "CREATE TABLE %s ( userid bigint, ck bigint" + cols + ", PRIMARY KEY(userid, ck))" +
                             " with compression = {'enabled': false}" + memtableSetup);
        execute("use " + keyspace + ";");

        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
        metadata = cfs.metadata();

        // Pre-build the update pool.  Partition keys are shuffled so the access order is random,
        // mirroring hashed partition keys.  Building here keeps allocation out of the timed loop.
        pool = new PartitionUpdate[poolSize];
        long[] keys = new long[poolSize];
        for (int i = 0; i < poolSize; ++i)
            keys[i] = i;
        Random rand = new Random(1);
        for (int i = poolSize - 1; i > 0; --i)
        {
            int j = rand.nextInt(i + 1);
            long t = keys[i]; keys[i] = keys[j]; keys[j] = t;
        }
        for (int i = 0; i < poolSize; ++i)
            pool[i] = buildUpdate(keys[i]);

        System.err.format("Setup done: mode=%s pool=%d columns=%d memtable=%s alloc=%s%n",
                          mode, poolSize, columns, memtableClass, DatabaseDescriptor.getMemtableAllocationType());
    }

    private PartitionUpdate buildUpdate(long key)
    {
        UpdateBuilder b = UpdateBuilder.create(metadata, key);
        for (int r = 0; r < rowsPerPartition; ++r)
        {
            b.newRow((long) r);
            for (int c = 0; c < columns; ++c)
                b.add("v" + c, key + c + r);
        }
        return b.build();
    }

    private Memtable currentMemtable()
    {
        return cfs.getTracker().getView().getCurrentMemtable();
    }

    @Benchmark
    @OperationsPerInvocation(BATCH)
    public void put() throws Throwable
    {
        Memtable mt = currentMemtable();
        for (int n = 0; n < BATCH; ++n)
        {
            PartitionUpdate update;
            if (mode == Mode.MERGE)
            {
                update = pool[(int) (cursor++ % poolSize)];
            }
            else
            {
                // INSERT: a fresh key each op, taken from the pool template but re-keyed by offset.
                long key = poolSize + cursor++;
                update = buildUpdate(key);
                if (++inserted >= INSERT_RESET_AT)
                {
                    cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
                    execute("TRUNCATE TABLE " + table);
                    inserted = 0;
                    mt = currentMemtable();
                }
            }

            try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
            {
                mt.put(update, UpdateTransaction.NO_OP, opGroup);
            }
        }
    }

    @TearDown(Level.Trial)
    public void teardown() throws Throwable
    {
        Memtable memtable = currentMemtable();
        Memtable.MemoryUsage usage = Memtable.getMemoryUsage(memtable);
        System.err.format("%n%s in %s mode: %d ops, %s live, %s%n",
                          memtable.getClass().getSimpleName(),
                          DatabaseDescriptor.getMemtableAllocationType(),
                          memtable.operationCount(),
                          FBUtilities.prettyPrintMemory(memtable.getLiveDataSize()),
                          usage);
        CQLTester.tearDownClass();
        CQLTester.cleanup();
    }
}
