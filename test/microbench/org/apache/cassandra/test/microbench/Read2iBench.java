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

import java.util.concurrent.TimeUnit;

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
import org.openjdk.jmh.infra.Blackhole;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.Index;

/**
 * A TIMED read A/B for the legacy-2i names read: the cursor read path versus the iterator read path.
 * It runs an index-backed {@code SELECT ... WHERE v = ?} and consumes every returned row.  This is the
 * same path {@code CursorReads}'s names read serves and the same one the compare and decode
 * optimizations changed; the allocation burn A/B measures bytes, this measures wall-clock.
 *
 * <p>The workload mirrors the burn test's scattered read ({@code Cursor2iBurnDifferentialTest}): a
 * table with an index on {@code v}, laid out as {@code partitions x clusteringsPerPartition = rowCount},
 * one sstable per partition, and every {@code stride}-th clustering carrying the target value so exactly
 * {@code matchedRows} rows match.  Both knobs are command-line configurable.  The dataset is built once
 * per trial and flushed to sstables with autocompaction off, so the measured time is the read only.
 *
 * <pre>
 *   ant microbench -Dbenchmark.name=Read2iBench \
 *       -Djmh.args="-p isCursor=true,false"
 *
 *   # confirm the knobs with a smaller config
 *   ant microbench -Dbenchmark.name=Read2iBench \
 *       -Djmh.args="-p isCursor=true,false -p rowCount=100000 -p matchedRows=5000"
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2)
@Threads(1)
@State(Scope.Benchmark)
public class Read2iBench extends CQLTester
{
    /** Target clusterings per partition; partition count is derived as rowCount / this, so the default
     *  1,000,000-row layout is 40 partitions of 25,000 rows, matching the burn's scattered A/B. */
    private static final int TARGET_CK_PER_PARTITION = 25_000;
    /** Rows per single-partition UNLOGGED BATCH; small so the batch stays under the size-fail threshold. */
    private static final int WRITE_BATCH_ROWS = 200;
    /** The indexed value the SELECT probes. */
    private static final long TARGET = 7L;

    @Param("1000000")
    protected int rowCount = 1_000_000;

    @Param("25000")
    protected int matchedRows = 25_000;

    @Param({ "true", "false" })
    protected boolean isCursor = true;

    private ColumnFamilyStore cfs;
    private boolean cursorReadsWas;
    private String selectedFormatWas;
    private String selectQuery;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CQLTester.setUpClass();
        beforeTest(); // JMH does not run JUnit @Before, so create the default keyspaces explicitly
        cursorReadsWas = DatabaseDescriptor.cursorReadsEnabled();
        selectedFormatWas = DatabaseDescriptor.getSelectedSSTableFormat().name();
        // Pin BTI: the cursor names read's per-block seeking path (the optimized code) is BTI.
        DatabaseDescriptor.setSelectedSSTableFormat("bti");
        DatabaseDescriptor.setCursorReadsEnabled(isCursor);

        createIndexedTable();
        cfs = getCurrentColumnFamilyStore();

        int clusteringsPerPartition = Math.min(TARGET_CK_PER_PARTITION, rowCount);
        int partitions = Math.max(1, rowCount / clusteringsPerPartition);
        long actualRows = (long) partitions * clusteringsPerPartition;
        int stride = Math.max(1, (int) (actualRows / matchedRows));

        long written = writeScatteredWorkload(partitions, clusteringsPerPartition, stride);
        long expectedMatches = written / stride;
        System.out.println("Read2iBench: isCursor=" + isCursor + " wrote " + written + " rows in "
                            + partitions + " partitions x " + clusteringsPerPartition + " ck, stride=" + stride
                            + " (expected matches=" + expectedMatches + "), " + cfs.getLiveSSTables().size()
                            + " live sstables");

        selectQuery = formatQuery("SELECT pk, ck FROM %s WHERE v = ?");
        // Sanity: the SELECT must actually match rows, or the benchmark measures nothing.
        long matched = 0;
        for (UntypedResultSet.Row r : executeFormattedQuery(selectQuery, TARGET))
        {
            r.getLong("pk");
            matched++;
        }
        if (matched == 0)
            throw new IllegalStateException("Read2iBench SELECT returned no rows; workload is empty");
        System.out.println("Read2iBench: SELECT WHERE v=" + TARGET + " returns " + matched + " rows");
    }

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v bigint, w bigint, PRIMARY KEY (pk, ck)) " +
                    "WITH compaction = {'class':'UnifiedCompactionStrategy'} " +
                    "AND memtable = 'trie' " +
                    "AND gc_grace_seconds = 864000");
        createIndex("CREATE INDEX ON %s(v)");

        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        table.disableAutoCompaction();
        for (Index idx : table.indexManager.listIndexes())
            idx.getBackingTable().ifPresent(ColumnFamilyStore::disableAutoCompaction);
    }

    /**
     * Writes {@code partitions} partitions of {@code clusteringsPerPartition} rows each, flushing after
     * every partition so the read opens one leg per sstable.  Every {@code stride}-th clustering carries
     * {@link #TARGET}; the rows in between carry distinct filler values, so an index-backed
     * {@code WHERE v = TARGET} gathers scattered clusterings with gap rows between them.
     */
    private long writeScatteredWorkload(int partitions, int clusteringsPerPartition, int stride) throws Throwable
    {
        String table = formatQuery("%s");
        long written = 0;
        long filler = TARGET + 1;
        for (int pk = 0; pk < partitions; pk++)
        {
            for (int ckBase = 0; ckBase < clusteringsPerPartition; ckBase += WRITE_BATCH_ROWS)
            {
                int chunk = Math.min(WRITE_BATCH_ROWS, clusteringsPerPartition - ckBase);
                StringBuilder batch = new StringBuilder("BEGIN UNLOGGED BATCH ");
                Object[] values = new Object[chunk * 4];
                for (int i = 0; i < chunk; i++)
                {
                    long ck = ckBase + i;
                    long v = (ck % stride == 0) ? TARGET : filler++;
                    batch.append("INSERT INTO ").append(table).append(" (pk, ck, v, w) VALUES (?, ?, ?, ?); ");
                    values[i * 4] = (long) pk;
                    values[i * 4 + 1] = ck;
                    values[i * 4 + 2] = v;
                    values[i * 4 + 3] = ck;
                }
                batch.append("APPLY BATCH");
                executeFormattedQuery(batch.toString(), values);
                written += chunk;
            }
            flush(); // one sstable per partition: the read opens a leg on each
        }
        return written;
    }

    @Benchmark
    public void readIndexed(Blackhole bh) throws Throwable
    {
        for (UntypedResultSet.Row r : executeFormattedQuery(selectQuery, TARGET))
        {
            bh.consume(r.getLong("pk"));
            bh.consume(r.getLong("ck"));
        }
    }

    @TearDown(Level.Trial)
    public void teardown() throws Throwable
    {
        DatabaseDescriptor.setCursorReadsEnabled(cursorReadsWas);
        DatabaseDescriptor.setSelectedSSTableFormat(selectedFormatWas);
        CQLTester.tearDownClass();
        CQLTester.cleanup();
    }
}
