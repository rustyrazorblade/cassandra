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

package org.apache.cassandra.db.compaction.differential;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.ActiveCompactionsTracker;
import org.apache.cassandra.db.compaction.CompactionPipelineCounts;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;

/**
 * Burn tests for legacy secondary-index maintenance on the cursor compaction path, at a scale a unit
 * test cannot reach.  Everything here uses BTI (the format the cursor path requires),
 * UnifiedCompactionStrategy and off-heap trie memtables, with a large gc_grace so tombstones are
 * retained across the run and purge cannot depend on the wall clock.
 *
 * <p>The oracle is the same as the unit differential test: whatever the iterator path does to the
 * index, the cursor path must do too.  Each run pins the TTL "now" so both paths make identical
 * purge and expiry decisions.
 *
 * <p>This is in test/burn, not test/unit, because each run writes millions of rows and compacts for
 * minutes.  All scale is overridable with system properties so the runs can be smoked small:
 *
 * <pre>
 *   ant test-burn -Dtest.name=Cursor2iBurnDifferentialTest \
 *       -Dtest.jvm.args="-Dcassandra.test.cursor2i.burn.d1.rows=5000
 *                        -Dcassandra.test.cursor2i.burn.d2.rows=5000"
 * </pre>
 *
 * <h2>Why the two deliverables use different oracles</h2>
 *
 * D1 compares the raw live index-CFS entries of the cursor path against the iterator path.  An
 * overwrite of an indexed cell to a NEW value does not remove the old index entry during compaction
 * (legacy-2i removal is death-driven; the orphan is filtered at read time).  Both paths leave the
 * SAME orphans, so a raw cross-path comparison is exact.
 *
 * D2 runs the cursor path alone and cannot compare against "the other path".  A from-scratch index
 * rebuild would be orphan-free and so would legitimately differ from the maintained index whenever
 * the workload overwrites indexed values.  The faithful, orphan-tolerant oracle is therefore a full
 * base-table recomputation: an index-backed {@code SELECT ... WHERE v = ?} must return exactly the
 * rows a direct base-table scan says carry that value.  Read-time filtering removes the orphans on
 * both sides, so this is exact.
 */
public class Cursor2iBurnDifferentialTest extends CQLTester
{
    protected static final Logger logger = LoggerFactory.getLogger(Cursor2iBurnDifferentialTest.class);

    private static final long SEED = 0x2C0FFEE2C0FFEEL;

    // D1: cursor vs iterator index parity at ~1,000,000 rows.
    private static final long D1_ROWS = CassandraRelevantProperties.TEST_CURSOR2I_BURN_D1_ROWS.getLong();
    // D2: cursor-only soundness at ~8,000,000 rows.
    private static final long D2_ROWS = CassandraRelevantProperties.TEST_CURSOR2I_BURN_D2_ROWS.getLong();

    private static final int DISTINCT_VALUES = CassandraRelevantProperties.TEST_CURSOR2I_BURN_VALUES.getInt();
    private static final int CLUSTERINGS_PER_PARTITION = CassandraRelevantProperties.TEST_CURSOR2I_BURN_CK.getInt();
    private static final int ROUNDS = CassandraRelevantProperties.TEST_CURSOR2I_BURN_ROUNDS.getInt();
    // how many distinct indexed values the SELECT samples probe
    private static final int SELECT_SAMPLE = CassandraRelevantProperties.TEST_CURSOR2I_BURN_SELECT_SAMPLE.getInt();

    // one clustering value written at this timestamp in adjacent rounds produces cross-sstable ties
    private static final long TIE_TIMESTAMP = 5000L;

    private boolean cursorCompactionWasEnabled;
    private String selectedFormatWas;

    @Before
    public void selectBti()
    {
        cursorCompactionWasEnabled = DatabaseDescriptor.cursorCompactionEnabled();
        selectedFormatWas = DatabaseDescriptor.getSelectedSSTableFormat().name();
        DatabaseDescriptor.setSelectedSSTableFormat("bti");
        DatabaseDescriptor.setCompactionThroughputMebibytesPerSec(0); // no rate limiting for the burn
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setCursorCompactionEnabled(cursorCompactionWasEnabled);
        DatabaseDescriptor.setSelectedSSTableFormat(selectedFormatWas);
    }

    // ---- Deliverable 1: 1M-row cursor-vs-iterator index differential --------------------------

    @Test
    public void differentialBurnMillionRows() throws Throwable
    {
        long rows = D1_ROWS;
        logger.info("D1 differential burn: rows={} distinctValues={} clusteringsPerPartition={} rounds={}",
                    rows, DISTINCT_VALUES, CLUSTERINGS_PER_PARTITION, ROUNDS);

        // Pin now once, so the iterator run and the cursor run make identical TTL/purge decisions.
        long nowSec = FBUtilities.nowInSeconds();

        String iteratorIndexDigest = null;
        String cursorIndexDigest = null;
        String iteratorSelectDigest = null;
        String cursorSelectDigest = null;

        for (boolean cursor : new boolean[]{ false, true })
        {
            createIndexedTable();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            writeWorkload(cfs, rows, new Random(SEED));

            long start = System.nanoTime();
            majorCompactPinned(cfs, cursor, nowSec);
            long millis = (System.nanoTime() - start) / 1_000_000;

            String indexDigest = indexDigest(cfs, nowSec);
            String selectDigest = sampledSelectDigest(cfs);
            logger.info("D1 {} path: compaction {} ms, {}", cursor ? "CURSOR" : "ITERATOR", millis, indexDigest);

            if (cursor)
            {
                cursorIndexDigest = indexDigest;
                cursorSelectDigest = selectDigest;
            }
            else
            {
                iteratorIndexDigest = indexDigest;
                iteratorSelectDigest = selectDigest;
            }
        }

        assertEquals("index-CFS content diverged between iterator and cursor paths (seed " + SEED + ')',
                     iteratorIndexDigest, cursorIndexDigest);
        assertEquals("index-backed SELECT results diverged between iterator and cursor paths (seed " + SEED + ')',
                     iteratorSelectDigest, cursorSelectDigest);
    }

    // ---- Deliverable 2: 8M-row cursor-only soundness ------------------------------------------

    @Test
    public void soundnessBurnEightMillionRows() throws Throwable
    {
        long rows = D2_ROWS;
        logger.info("D2 soundness burn (cursor only): rows={} distinctValues={} clusteringsPerPartition={} rounds={}",
                    rows, DISTINCT_VALUES, CLUSTERINGS_PER_PARTITION, ROUNDS);

        long nowSec = FBUtilities.nowInSeconds();
        createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        writeWorkload(cfs, rows, new Random(SEED));

        PeakHeapSampler sampler = PeakHeapSampler.start();
        long start = System.nanoTime();
        majorCompactPinned(cfs, true, nowSec); // cursor path; asserts the cursor pipeline ran
        long millis = (System.nanoTime() - start) / 1_000_000;
        long peakMib = sampler.stop() >> 20;

        logger.info("D2 cursor compaction of {} rows: {} ms, peak used heap {} MiB", rows, millis, peakMib);

        // Oracle: index-backed SELECT must equal a direct base-table scan, over a sample of values.
        assertIndexBackedSelectsMatchBaseScan(cfs, nowSec);
        logger.info("D2 soundness burn OK: no crash, cursor pipeline ran, index-backed SELECTs match the base scan " +
                    "for {} sampled values", SELECT_SAMPLE);
    }

    // ---- fixture ------------------------------------------------------------------------------

    /** BTI + UnifiedCompactionStrategy + off-heap trie memtable + a legacy index on a regular column. */
    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v bigint, w bigint, PRIMARY KEY (pk, ck)) " +
                    "WITH compaction = {'class':'UnifiedCompactionStrategy'} " +
                    "AND memtable = 'trie' " +
                    "AND gc_grace_seconds = 864000");
        createIndex("CREATE INDEX ON %s(v)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (Index idx : cfs.indexManager.listIndexes())
            idx.getBackingTable().ifPresent(ColumnFamilyStore::disableAutoCompaction);
    }

    /**
     * Writes {@code targetRows} across {@code ROUNDS} flushed sstables, with a heavy mutation mix.  The
     * clustering window shifts by half its width each round so consecutive sstables overlap and really
     * merge.  Uses {@code execute()} so writes flow through the memtable, which is the ONLY path that
     * maintains a legacy index; a direct sstable side-load would leave the index empty.
     */
    private void writeWorkload(ColumnFamilyStore cfs, long targetRows, Random rnd)
    {
        long rowsPerRound = Math.max(1, targetRows / ROUNDS);
        long partitionSpace = Math.max(1, targetRows / CLUSTERINGS_PER_PARTITION);
        int ckStride = Math.max(1, CLUSTERINGS_PER_PARTITION / 2);

        String insert = "INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?)";
        String insertTtl = insert + " USING TTL 40000";
        String insertTie = "INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP " + TIE_TIMESTAMP;

        for (int round = 0; round < ROUNDS; round++)
        {
            long ckBase = (long) round * ckStride;
            for (long i = 0; i < rowsPerRound; i++)
            {
                long pk = (round * 1_299_709L + i) % partitionSpace; // rounds overlap on pk
                long ck = ckBase + (i % CLUSTERINGS_PER_PARTITION);
                long v = Math.floorMod(i * 2_654_435_761L + round, DISTINCT_VALUES);
                long w = i;

                int roll = rnd.nextInt(100);
                if (roll < 6)
                    execute(insertTtl, pk, ck, v, w);                       // ~6% TTL
                else if (roll < 12)
                    execute(insertTie, pk, ck, v);                          // ~6% at the tie timestamp
                else if (roll < 18)
                    execute("DELETE v FROM %s WHERE pk = ? AND ck = ?", pk, ck);   // ~6% cell delete
                else if (roll < 22)
                    execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);     // ~4% row delete
                else if (roll < 24)
                    execute("UPDATE %s SET v = ? WHERE pk = ? AND ck = ?",
                            (long) Math.floorMod(v + 1, DISTINCT_VALUES), pk, ck); // ~2% value overwrite (orphan maker)
                else
                    execute(insert, pk, ck, v, w);                          // the rest: plain insert
            }

            // deletes that span rows and partitions, scaled to the partition space
            for (int d = 0; d < Math.max(1, rowsPerRound / 200); d++)
            {
                long pk = (round * 41L + d * 17L) % partitionSpace;
                long lo = ckBase + (d % CLUSTERINGS_PER_PARTITION);
                execute("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", pk, lo, lo + 3); // range delete
            }
            for (int d = 0; d < Math.max(1, rowsPerRound / 500); d++)
                execute("DELETE FROM %s WHERE pk = ?", (round * 53L + d * 29L) % partitionSpace); // partition delete

            flush();
            if ((round + 1) % 5 == 0 || round == ROUNDS - 1)
                logger.info("workload round {}/{} flushed ({} live sstables)", round + 1, ROUNDS,
                            cfs.getLiveSSTables().size());
        }
    }

    // ---- compaction driver --------------------------------------------------------------------

    /**
     * Major-compacts every live sstable in one task, on the requested path, with the TTL "now" pinned.
     * Asserts the requested pipeline actually ran, so a silent fallback cannot compare a path with itself.
     */
    private void majorCompactPinned(ColumnFamilyStore cfs, boolean cursor, long nowSec) throws Exception
    {
        DatabaseDescriptor.setCursorCompactionEnabled(cursor);
        long gcBefore = cfs.getDefaultGcBefore(nowSec);
        Set<SSTableReader> inputs = new HashSet<>(cfs.getLiveSSTables());
        assertFalse("workload produced no input sstables", inputs.isEmpty());
        LifecycleTransaction txn = cfs.getTracker().tryModify(inputs, OperationType.COMPACTION);
        assertNotNull("unable to mark inputs compacting", txn);
        CompactionPipelineCounts before = CompactionPipelineCounts.mark();
        new CompactionTask(cfs, txn, gcBefore, false).setNowInSecondsSupplier(() -> nowSec)
                                                     .execute(ActiveCompactionsTracker.NOOP);
        CompactionPipelineCounts.assertPipelineRan(cursor, before);
    }

    // ---- index-CFS digest (memory-flat, canonical) --------------------------------------------

    /**
     * A SHA-256 over the live entries of the single legacy index, read in canonical order: index
     * partitions (one per distinct indexed value) sorted by token, each merged-read so removal
     * tombstones drop out.  The index CFS has only ~DISTINCT_VALUES partitions, so enumerating the
     * keys is cheap; the digest keeps memory flat regardless of posting-list size.
     */
    private String indexDigest(ColumnFamilyStore baseCfs, long nowSec) throws Exception
    {
        Index index = baseCfs.indexManager.listIndexes().iterator().next();
        ColumnFamilyStore indexCfs = index.getBackingTable().orElseThrow(() -> new AssertionError("no backing index table"));
        indexCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        List<DecoratedKey> keys = new ArrayList<>();
        Set<DecoratedKey> seen = new HashSet<>();
        for (SSTableReader sstable : indexCfs.getLiveSSTables())
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        if (seen.add(partition.partitionKey()))
                            keys.add(partition.partitionKey());
                    }
                }
            }
        }
        keys.sort(Comparator.naturalOrder());

        MessageDigest md = MessageDigest.getInstance("SHA-256");
        long liveEntries = 0;
        for (DecoratedKey key : keys)
        {
            String valueHex = ByteBufferUtil.bytesToHex(key.getKey());
            SinglePartitionReadCommand command =
                SinglePartitionReadCommand.create(indexCfs.metadata(), nowSec, key,
                                                  ColumnFilter.all(indexCfs.metadata()),
                                                  new ClusteringIndexSliceFilter(Slices.with(indexCfs.metadata().comparator, Slice.ALL), false));
            try (ReadExecutionController controller = command.executionController();
                 UnfilteredRowIterator iter = command.queryMemtableAndDisk(indexCfs, controller))
            {
                while (iter.hasNext())
                {
                    Unfiltered unfiltered = iter.next();
                    if (!unfiltered.isRow())
                        continue;
                    Row row = (Row) unfiltered;
                    if (!row.hasLiveData(nowSec, false))
                        continue;
                    md.update((valueHex + '|' + row.clustering().toString(indexCfs.metadata()) + '\n').getBytes(StandardCharsets.UTF_8));
                    liveEntries++;
                }
            }
        }
        return "index sha256:" + Hex.bytesToHex(md.digest()) + " partitions=" + keys.size() + " liveEntries=" + liveEntries;
    }

    // ---- sampled index-backed SELECT digest (D1 cross-path) -----------------------------------

    /** A digest of {@code SELECT pk, ck WHERE v = ?} results for a fixed sample of indexed values. */
    private String sampledSelectDigest(ColumnFamilyStore cfs) throws Throwable
    {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        long rowCount = 0;
        for (long value : sampleValues())
        {
            List<String> rows = new ArrayList<>();
            for (org.apache.cassandra.cql3.UntypedResultSet.Row r : execute("SELECT pk, ck FROM %s WHERE v = ?", value))
                rows.add(r.getLong("pk") + "," + r.getLong("ck"));
            rows.sort(Comparator.naturalOrder());
            md.update((value + "->" + rows + '\n').getBytes(StandardCharsets.UTF_8));
            rowCount += rows.size();
        }
        return "select sha256:" + Hex.bytesToHex(md.digest()) + " sampledRows=" + rowCount;
    }

    // ---- D2 oracle: index-backed SELECT vs a direct base scan ---------------------------------

    /**
     * For a sample of indexed values, asserts the index-backed {@code SELECT ... WHERE v = ?} returns
     * exactly the rows a direct base-table scan attributes to that value.  Ground truth is built in one
     * base scan reading the live {@code v} cell of every row, so it never trusts the index.
     */
    private void assertIndexBackedSelectsMatchBaseScan(ColumnFamilyStore cfs, long nowSec) throws Throwable
    {
        long[] sample = sampleValues();
        Set<Long> sampled = new HashSet<>();
        for (long v : sample)
            sampled.add(v);

        // value -> sorted set of "pk,ck" for live base rows carrying that value (only sampled values kept)
        Map<Long, TreeSet<String>> groundTruth = new LinkedHashMap<>();
        for (long v : sample)
            groundTruth.put(v, new TreeSet<>());

        ColumnMetadata vColumn = cfs.metadata().getColumn(ByteBufferUtil.bytes("v"));
        assertNotNull("v column not found", vColumn);

        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        long pk = ByteBufferUtil.toLong(partition.partitionKey().getKey());
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            if (!unfiltered.isRow())
                                continue;
                            Row row = (Row) unfiltered;
                            Cell<?> cell = row.getCell(vColumn);
                            if (cell == null || !cell.isLive(nowSec))
                                continue;
                            long value = ByteBufferUtil.toLong(cell.buffer());
                            if (!sampled.contains(value))
                                continue;
                            long ck = ByteBufferUtil.toLong(row.clustering().bufferAt(0));
                            groundTruth.get(value).add(pk + "," + ck);
                        }
                    }
                }
            }
        }

        for (long value : sample)
        {
            TreeSet<String> fromIndex = new TreeSet<>();
            for (org.apache.cassandra.cql3.UntypedResultSet.Row r : execute("SELECT pk, ck FROM %s WHERE v = ?", value))
                fromIndex.add(r.getLong("pk") + "," + r.getLong("ck"));
            assertEquals("index-backed SELECT for v=" + value + " does not match the base-table scan " +
                         "(index has " + fromIndex.size() + " rows, base scan has " + groundTruth.get(value).size() + ')',
                         groundTruth.get(value), fromIndex);
        }
    }

    /** A fixed, evenly spread sample of indexed values in {@code [0, DISTINCT_VALUES)}. */
    private long[] sampleValues()
    {
        int n = Math.min(SELECT_SAMPLE, DISTINCT_VALUES);
        long[] values = new long[n];
        int step = Math.max(1, DISTINCT_VALUES / n);
        for (int i = 0; i < n; i++)
            values[i] = (long) (i * step) % DISTINCT_VALUES;
        return values;
    }

    // ---- peak heap sampler --------------------------------------------------------------------

    /** Samples used heap on a daemon thread and reports the peak seen between start and stop. */
    private static final class PeakHeapSampler
    {
        private volatile boolean running = true;
        private volatile long peak = 0;
        private final Thread thread;

        private PeakHeapSampler()
        {
            thread = new Thread(() -> {
                Runtime rt = Runtime.getRuntime();
                while (running)
                {
                    peak = Math.max(peak, rt.totalMemory() - rt.freeMemory());
                    try { Thread.sleep(50); } catch (InterruptedException e) { return; }
                }
            }, "cursor2i-burn-heap-sampler");
            thread.setDaemon(true);
        }

        static PeakHeapSampler start()
        {
            PeakHeapSampler s = new PeakHeapSampler();
            s.thread.start();
            return s;
        }

        long stop()
        {
            running = false;
            thread.interrupt();
            return peak;
        }
    }
}
