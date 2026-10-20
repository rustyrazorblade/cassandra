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

package org.apache.cassandra.flight;

import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.openjdk.jmh.annotations.AuxCounters;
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

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;

/**
 * One bulk read split (DoGet) over the whole ring, in process: the real {@link BulkReadScan} and
 * {@link ArrowRangeReadSink} on the cursor path, into a Flight listener that unloads each batch and
 * drops it.  The table is the {@code fact} table of the easy-stress {@code BulkReadDataset}: 17
 * columns, with a static text column, a decimal, a uuid, a {@code frozen<set<int>>} and a non-frozen
 * {@code map<text, int>}, 100 rows per partition, written once and flushed into one sstable.
 *
 * <p>Projections ({@code projection}): {@code all} is {@code SELECT *} (the cluster's Q2), {@code three}
 * is {@code SELECT pk, i64, bucket} (Q3).
 *
 * <p>Results: {@code split} is splits per second; the counters {@code rows} and {@code allocatedBytes}
 * are rows sent and bytes allocated on the scan thread, per second, and {@code cpuNanos} is the scan
 * thread's CPU time.  Each iteration prints bytes per row and CPU nanoseconds per row, which depend
 * less on other load on the machine than rows per second do.
 * <pre>
 *   ant microbench -Dno-build-test=true -Dbenchmark.name=BulkReadScanBench -Djmh.args="-p rows=200000"
 * </pre>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = { "-Xms4G", "-Xmx4G", "-XX:+AlwaysPreTouch",
                                   "-Dcassandra.config.allow_system_properties=true",
                                   "-Dcassandra.settings.file_cache_enabled=false",
                                   "-Dcassandra.settings.key_cache_size=0MiB",
                                   "-Dcassandra.settings.row_cache_size=0MiB",
                                   "-Dcassandra.settings.memtable_allocation_type=offheap_objects" })
@Threads(1)
@State(Scope.Benchmark)
public class BulkReadScanBench extends CQLTester
{
    private static final int ROWS_PER_PARTITION = 100;
    private static final long BASE_TIME_MILLIS = 1_700_000_000_000L;
    private static final long WRITE_TIMESTAMP = 1_000_000L;

    @Param({ "200000" })
    public int rows;

    @Param({ "all", "three" })
    public String projection;

    @Param({ "bti" })
    public String format;

    private static final com.sun.management.ThreadMXBean THREADS = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();

    private BufferAllocator allocator;
    private BulkReadStatement statement;
    private SelectStatement select;
    private List<ByteBuffer> bounds;
    private long nowInSec;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CQLTester.setUpClass();
        beforeTest(); // JMH does not run JUnit @Before
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        DatabaseDescriptor.setCursorReadsEnabled(true);
        DatabaseDescriptor.setCursorRangeReadsEnabled(true);

        String table = createTable("CREATE TABLE %s (pk bigint, event_time timestamp, row_id bigint, region text static, " +
                                   "i32 int, i64 bigint, bucket int, name text, amount decimal, uid uuid, ref_id bigint, " +
                                   "g_low int, g_mid int, g_high bigint, dim2_id int, tags frozen<set<int>>, attrs map<text, int>, " +
                                   "PRIMARY KEY ((pk), event_time, row_id)) " +
                                   "WITH compression = {'class': 'LZ4Compressor'} " +
                                   "AND compaction = {'class': 'UnifiedCompactionStrategy'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        write();
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        String columns = "all".equals(projection) ? "*" : "pk, i64, bucket";
        String sql = "SELECT " + columns + " FROM " + KEYSPACE + '.' + table + " WHERE token(pk) > ? AND token(pk) <= ?";
        statement = BulkReadStatement.analyze(sql, BulkReadStatement.parse(sql), Schema.instance::getTableMetadata);
        select = CassandraBackend.cqlSelect(statement);
        bounds = List.of(LongType.instance.decompose(Long.MIN_VALUE), LongType.instance.decompose(Long.MAX_VALUE));
        nowInSec = FBUtilities.nowInSeconds();
        allocator = new RootAllocator();

        long sent = scanOnce(new DiscardingListener());
        if (sent != rows)
            throw new IllegalStateException("The split sent " + sent + " rows, expected " + rows);
        System.out.printf("BulkReadScanBench: format=%s rows=%d projection=%s sstables=%d%n",
                          format, rows, projection, cfs.getLiveSSTables().size());
    }

    /** The fact rows of the easy-stress dataset, simplified: the same types, shapes and value sizes. */
    private void write() throws Throwable
    {
        String insert = "INSERT INTO %s (pk, event_time, row_id, region, i32, i64, bucket, name, amount, uid, ref_id, " +
                        "g_low, g_mid, g_high, dim2_id, tags, attrs) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
                        "USING TIMESTAMP " + WRITE_TIMESTAMP;
        java.util.SplittableRandom random = new java.util.SplittableRandom(20261018L);
        for (long index = 0; index < rows; index++)
        {
            long pk = index / ROWS_PER_PARTITION;
            Set<Integer> tags = new TreeSet<>();
            int tagCount = 1 + random.nextInt(3);
            for (int i = 0; i < tagCount; i++)
                tags.add(random.nextInt(100));
            Map<String, Integer> attrs = new TreeMap<>();
            int attrCount = 1 + random.nextInt(3);
            for (int i = 0; i < attrCount; i++)
                attrs.put("k" + random.nextInt(10), random.nextInt(1000));
            execute(insert, pk, new java.util.Date(BASE_TIME_MILLIS + index * 10), index, "region-" + Math.floorMod(pk, 50),
                    random.nextInt(), random.nextLong(1_000_000_000L), random.nextInt(10_000), "name-" + random.nextInt(1_000_000),
                    BigDecimal.valueOf(random.nextLong(10_000_000L), 2), new UUID(random.nextLong(), random.nextLong()),
                    random.nextLong(1_000_000L), random.nextInt(10), random.nextInt(10_000), random.nextLong(1_000_000L),
                    random.nextInt(1_000), tags, attrs);
        }
    }

    @TearDown(Level.Trial)
    public void teardown() throws Throwable
    {
        allocator.close();
        CQLTester.tearDownClass();
    }

    /** Rows and bytes allocated on the scan thread, per operation. */
    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.OPERATIONS)
    public static class Counters
    {
        public long rows;
        public long allocatedBytes;
        public long cpuNanos;

        @Setup(Level.Iteration)
        public void reset()
        {
            rows = 0;
            allocatedBytes = 0;
            cpuNanos = 0;
        }

        @TearDown(Level.Iteration)
        public void report()
        {
            System.out.printf("%nBulkReadScanBench: %d rows, %.1f B/row allocated, %.1f CPU ns/row, %.0f rows/CPU-s%n", rows,
                              rows == 0 ? 0.0 : (double) allocatedBytes / rows, rows == 0 ? 0.0 : (double) cpuNanos / rows,
                              cpuNanos == 0 ? 0.0 : rows * 1e9 / cpuNanos);
        }
    }

    @Benchmark
    public long split(Counters counters)
    {
        long threadId = Thread.currentThread().threadId();
        long allocatedBefore = THREADS.getThreadAllocatedBytes(threadId);
        long cpuBefore = THREADS.getCurrentThreadCpuTime();
        long sent = scanOnce(new DiscardingListener());
        counters.cpuNanos += THREADS.getCurrentThreadCpuTime() - cpuBefore;
        counters.allocatedBytes += THREADS.getThreadAllocatedBytes(threadId) - allocatedBefore;
        counters.rows += sent;
        return sent;
    }

    private long scanOnce(DiscardingListener listener)
    {
        BulkReadScan scan = BulkReadScan.open(statement, select, bounds, null, nowInSec, listener);
        scan.run(allocator);
        if (listener.failure != null)
            throw new IllegalStateException("The split failed", listener.failure);
        if (!listener.completed)
            throw new IllegalStateException("The split did not complete");
        return listener.rows;
    }

    /** Unloads each batch as the Flight stream does, then drops it. */
    private static final class DiscardingListener implements ServerStreamListener
    {
        private VectorSchemaRoot root;
        long rows;
        boolean completed;
        Throwable failure;

        @Override
        public boolean isCancelled()
        {
            return false;
        }

        @Override
        public void setOnCancelHandler(Runnable handler)
        {
        }

        @Override
        public boolean isReady()
        {
            return true;
        }

        @Override
        public void setOnReadyHandler(Runnable handler)
        {
        }

        @Override
        public void start(VectorSchemaRoot root, DictionaryProvider dictionaries, IpcOption option)
        {
            this.root = root;
        }

        @Override
        public void putNext()
        {
            putNext(null);
        }

        @Override
        public void putNext(ArrowBuf metadata)
        {
            try (ArrowRecordBatch batch = new VectorUnloader(root).getRecordBatch())
            {
                rows += batch.getLength();
            }
            if (metadata != null)
                metadata.close();
        }

        @Override
        public void putMetadata(ArrowBuf metadata)
        {
            metadata.close();
        }

        @Override
        public void error(Throwable t)
        {
            failure = t;
        }

        @Override
        public void completed()
        {
            completed = true;
        }
    }
}
