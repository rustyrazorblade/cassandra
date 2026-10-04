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

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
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
import org.apache.cassandra.db.CursorReads;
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
import static org.junit.Assert.assertTrue;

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
 * <p>For the read-path allocation A/Bs, add {@code -XX:-UseTLAB} to {@code -Dtest.jvm.args}.  The
 * per-thread allocation counters round to whole TLAB chunks while TLABs are on, which quantizes the
 * per-sweep deltas; disabling TLABs removes that quantization and tightens the measurement.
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

    // The 1,000,000-row / 100,000-match read A/B shape (partitions x ck = rows; rows / stride = matches).
    private static final int MATCH_PARTITIONS = CassandraRelevantProperties.TEST_CURSOR2I_BURN_MATCH_PARTITIONS.getInt();
    private static final int MATCH_CK = CassandraRelevantProperties.TEST_CURSOR2I_BURN_MATCH_CK.getInt();
    private static final int MATCH_STRIDE = CassandraRelevantProperties.TEST_CURSOR2I_BURN_MATCH_STRIDE.getInt();
    // Seconds to hold a read-only async-profiler window open after the A/B; 0 skips profiling.
    private static final int PROFILE_SECONDS = CassandraRelevantProperties.TEST_CURSOR2I_BURN_PROFILE_SECONDS.getInt();
    // Rows per single-partition UNLOGGED BATCH when loading the scattered workload; kept small so the
    // batch stays under the batch-size fail threshold.
    private static final int SCATTERED_WRITE_BATCH_ROWS = 200;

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

    // ---- Deliverable 3: read-path 2i base fetch through the cursor names read (CASSANDRA-20428) ---

    /**
     * Read-path A/B at burn scale: the 2i base-table fetch ({@code CompositesSearcher.queryDataFromIndex})
     * issues a {@link org.apache.cassandra.db.filter.ClusteringIndexNamesFilter} read, which now routes
     * through the cursor names read.  This runs the sampled index-backed {@code SELECT ... WHERE v = ?}
     * workload with cursor reads OFF (iterator names) and ON (cursor names) and asserts the results are
     * identical, and that the cursor path actually served sstable legs (no silent fallback).
     *
     * The workload is not compacted, so each partition spans many flushed sstables — the timestamp-order
     * names read reads them one at a time, which is exactly the path this patch changes.
     */
    @Test
    public void readPathBurnMillionRows() throws Throwable
    {
        long rows = D1_ROWS;
        logger.info("read-path burn: rows={} distinctValues={} clusteringsPerPartition={} rounds={} " +
                    "(2i base fetch: iterator names vs cursor names read)",
                    rows, DISTINCT_VALUES, CLUSTERINGS_PER_PARTITION, ROUNDS);

        createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        writeWorkload(cfs, rows, new Random(SEED));
        logger.info("read-path burn: {} live sstables after workload", cfs.getLiveSSTables().size());

        boolean readsWere = DatabaseDescriptor.cursorReadsEnabled();
        try
        {
            DatabaseDescriptor.setCursorReadsEnabled(false);
            String iteratorSelectDigest = sampledSelectDigest(cfs);

            DatabaseDescriptor.setCursorReadsEnabled(true);
            long legsBefore = CursorReads.sstableLegsServed();
            String cursorSelectDigest = sampledSelectDigest(cfs);
            long legsServed = CursorReads.sstableLegsServed() - legsBefore;

            assertEquals("index-backed SELECT results diverged between iterator and cursor read paths (seed " + SEED + ')',
                         iteratorSelectDigest, cursorSelectDigest);
            assertTrue("cursor read path served no sstable leg for the 2i base fetch (silent fallback?)",
                       legsServed > 0);
            logger.info("read-path burn OK: iterator == cursor names read; cursor served {} sstable legs", legsServed);
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(readsWere);
        }
    }

    /**
     * Read-path allocation A/B (the read-side ROI metric): measures bytes allocated running the
     * index-backed {@code SELECT ... WHERE v = ?} workload with cursor reads OFF (iterator names) and
     * ON (cursor names).  Allocation is summed across all live threads (the read stage allocates off
     * the test thread) with {@code ThreadMXBean.getThreadAllocatedBytes}, so it is deterministic and
     * insensitive to CPU contention — it does not need the machine-global JMH lock.
     *
     * The result-set materialization is identical on both paths, so it cancels in the delta; what
     * remains is the base-table fetch difference (iterator names read vs cursor names read).
     */
    @Test
    public void readPathAllocationAB() throws Throwable
    {
        long rows = D1_ROWS;
        int warmup = 30;
        int measured = 10;
        logger.info("read-path alloc A/B: rows={} warmup={} measured={} sweeps (each sweep = {} sampled SELECTs)",
                    rows, warmup, measured, Math.min(SELECT_SAMPLE, DISTINCT_VALUES));

        createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        writeWorkload(cfs, rows, new Random(SEED));
        logger.info("read-path alloc A/B: {} live sstables after workload", cfs.getLiveSSTables().size());

        boolean readsWere = DatabaseDescriptor.cursorReadsEnabled();
        try
        {
            long rowsPerSweep = drainSampledSelects(cfs); // also confirms the workload returns rows
            AbResult ab = measureAb(() -> drainSampledSelects(cfs), warmup, measured);

            double pct = ab.iteratorFloor == 0 ? 0.0 : (100.0 * ab.pairedDeltaMedian / ab.iteratorFloor);
            logger.info("READ-PATH ALLOC A/B RESULT (rows={}, sstables={}, rowsPerSweep={}):", rows,
                        cfs.getLiveSSTables().size(), rowsPerSweep);
            logger.info("  iterator names read (floor): {} B/sweep ({} B/row)", ab.iteratorFloor,
                        rowsPerSweep == 0 ? 0 : ab.iteratorFloor / rowsPerSweep);
            logger.info("  cursor   names read (floor): {} B/sweep ({} B/row)", ab.cursorFloor,
                        rowsPerSweep == 0 ? 0 : ab.cursorFloor / rowsPerSweep);
            logger.info("  delta (cursor - iterator, paired median): {} B/sweep ({}{}%)",
                        ab.pairedDeltaMedian, ab.pairedDeltaMedian >= 0 ? "+" : "", String.format("%.2f", pct));
            logger.info("  delta (floors): {} B/sweep", ab.cursorFloor - ab.iteratorFloor);
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(readsWere);
        }
    }

    /**
     * Scattered-names allocation A/B (the covering-slice ROI metric): the high-cardinality
     * {@link #readPathAllocationAB} gathers about one matching clustering per partition, so its
     * covering slice equals its point slice and the gap-row skip never fires.  This builds the
     * OPPOSITE shape: a low-cardinality index where {@code WHERE v = ?} gathers many matching
     * clusterings in one partition, with non-matching rows in the gaps between them.  That is where
     * the covering slice spans far more rows than the point slices emit, so the cursor names read's
     * gap-row skip must bring its allocation to at or below the iterator names read.
     */
    @Test
    public void readPathAllocationABScattered() throws Throwable
    {
        int partitions = 200;
        int clusteringsPerPartition = 500;
        int matchStride = 5; // every 5th clustering matches; the other 4 are gap rows
        long target = 7L;
        int warmup = 30;
        int measured = 10;

        createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long written = writeScatteredWorkload(cfs, partitions, clusteringsPerPartition, matchStride, target);
        logger.info("scattered alloc A/B: wrote {} rows, {} live sstables, matchStride={} (gap rows per match = {})",
                    written, cfs.getLiveSSTables().size(), matchStride, matchStride - 1);

        boolean readsWere = DatabaseDescriptor.cursorReadsEnabled();
        try
        {
            long rowsPerSweep = drainScattered(cfs, target);
            assertTrue("scattered scenario returned no rows", rowsPerSweep > 0);
            AbResult ab = measureAb(() -> drainScattered(cfs, target), warmup, measured);

            double pct = ab.iteratorFloor == 0 ? 0.0 : (100.0 * ab.pairedDeltaMedian / ab.iteratorFloor);
            logger.info("SCATTERED-NAMES ALLOC A/B RESULT (partitions={}, ck/partition={}, matchStride={}, rowsPerSweep={}):",
                        partitions, clusteringsPerPartition, matchStride, rowsPerSweep);
            logger.info("  iterator names read (floor): {} B/sweep ({} B/row)", ab.iteratorFloor,
                        rowsPerSweep == 0 ? 0 : ab.iteratorFloor / rowsPerSweep);
            logger.info("  cursor   names read (floor): {} B/sweep ({} B/row)", ab.cursorFloor,
                        rowsPerSweep == 0 ? 0 : ab.cursorFloor / rowsPerSweep);
            logger.info("  delta (cursor - iterator, paired median): {} B/sweep ({}{}%)",
                        ab.pairedDeltaMedian, ab.pairedDeltaMedian >= 0 ? "+" : "", String.format("%.2f", pct));
            logger.info("  delta (floors): {} B/sweep", ab.cursorFloor - ab.iteratorFloor);
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(readsWere);
        }
    }

    /**
     * At-scale allocation A/B: the covering-slice O(n) case.  Few matches per partition, a huge span
     * between them, so {@code WHERE v = target} gathers a handful of point slices whose covering slice
     * [firstName..lastName] spans thousands of rows.  The iterator names read seeks to each name (O(k));
     * the cursor covering-slice walk must not allocate O(n) over the whole span.  This is the shape that
     * matters at scale, not the single-row-per-partition fixed overhead.
     */
    @Test
    public void readPathAllocationABLargeSpan() throws Throwable
    {
        int partitions = 40;
        int clusteringsPerPartition = 5000;
        int matchStride = 2500; // 2 matches per partition, ~2499 gap rows between them
        long target = 7L;
        int warmup = 30;
        int measured = 10;

        createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long written = writeScatteredWorkload(cfs, partitions, clusteringsPerPartition, matchStride, target);
        logger.info("large-span alloc A/B: wrote {} rows, {} live sstables, matchStride={} (gap rows per match = {})",
                    written, cfs.getLiveSSTables().size(), matchStride, matchStride - 1);

        boolean readsWere = DatabaseDescriptor.cursorReadsEnabled();
        try
        {
            long rowsPerSweep = drainScattered(cfs, target);
            assertTrue("large-span scenario returned no rows", rowsPerSweep > 0);
            AbResult ab = measureAb(() -> drainScattered(cfs, target), warmup, measured);

            double pct = ab.iteratorFloor == 0 ? 0.0 : (100.0 * ab.pairedDeltaMedian / ab.iteratorFloor);
            logger.info("LARGE-SPAN ALLOC A/B RESULT (partitions={}, ck/partition={}, matchStride={}, rowsPerSweep={}):",
                        partitions, clusteringsPerPartition, matchStride, rowsPerSweep);
            logger.info("  iterator names read (floor): {} B/sweep ({} B/row)", ab.iteratorFloor,
                        rowsPerSweep == 0 ? 0 : ab.iteratorFloor / rowsPerSweep);
            logger.info("  cursor   names read (floor): {} B/sweep ({} B/row)", ab.cursorFloor,
                        rowsPerSweep == 0 ? 0 : ab.cursorFloor / rowsPerSweep);
            logger.info("  delta (cursor - iterator, paired median): {} B/sweep ({}{}%)",
                        ab.pairedDeltaMedian, ab.pairedDeltaMedian >= 0 ? "+" : "", String.format("%.2f", pct));
            logger.info("  delta (floors): {} B/sweep", ab.cursorFloor - ab.iteratorFloor);
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(readsWere);
        }
    }

    /**
     * The headline read A/B: 1,000,000 rows, of which 100,000 match the index query.  This is the shape
     * the user asks for — a large table where the index-backed {@code WHERE v = target} returns a big
     * result set (a 10% match rate).  The matches are dense (one every {@code MATCH_STRIDE} clusterings),
     * so each row-index block holds several matches; the per-block seeking names read groups them and
     * walks each block once, which is where the cursor path must not regress against the iterator.
     *
     * <p>The A/B always runs and is deterministic (thread-allocation counters, no JMH lock).  If
     * {@code cassandra.test.cursor2i.burn.profile.seconds > 0}, the same cursor read is then held hot for
     * that many seconds while async-profiler samples it, so the flamegraph reflects only the read path.
     */
    @Test
    public void readPathAllocationABMillionRows100kMatches() throws Throwable
    {
        int partitions = MATCH_PARTITIONS;
        int clusteringsPerPartition = MATCH_CK;
        int matchStride = MATCH_STRIDE;
        long target = 7L;
        int warmup = 30;
        int measured = 10;

        createIndexedTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long written = writeScatteredWorkload(cfs, partitions, clusteringsPerPartition, matchStride, target);
        long expectedMatches = written / matchStride;
        logger.info("1M/100k read A/B: wrote {} rows, {} live sstables, matchStride={} (expected matches = {})",
                    written, cfs.getLiveSSTables().size(), matchStride, expectedMatches);

        boolean readsWere = DatabaseDescriptor.cursorReadsEnabled();
        try
        {
            long rowsPerSweep = drainScattered(cfs, target);
            assertTrue("1M/100k scenario returned no rows", rowsPerSweep > 0);
            AbResult ab = measureAb(() -> drainScattered(cfs, target), warmup, measured);

            double pct = ab.iteratorFloor == 0 ? 0.0 : (100.0 * ab.pairedDeltaMedian / ab.iteratorFloor);
            logger.info("1M/100k ALLOC A/B RESULT (rows={}, sstables={}, matchStride={}, rowsPerSweep={}):",
                        written, cfs.getLiveSSTables().size(), matchStride, rowsPerSweep);
            logger.info("  iterator names read (floor): {} B/sweep ({} B/row)", ab.iteratorFloor,
                        rowsPerSweep == 0 ? 0 : ab.iteratorFloor / rowsPerSweep);
            logger.info("  cursor   names read (floor): {} B/sweep ({} B/row)", ab.cursorFloor,
                        rowsPerSweep == 0 ? 0 : ab.cursorFloor / rowsPerSweep);
            logger.info("  delta (cursor - iterator, paired median): {} B/sweep ({}{}%)",
                        ab.pairedDeltaMedian, ab.pairedDeltaMedian >= 0 ? "+" : "", String.format("%.2f", pct));
            logger.info("  delta (floors): {} B/sweep", ab.cursorFloor - ab.iteratorFloor);

            profileReadWindow(cfs, target, rowsPerSweep);
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(readsWere);
        }
    }

    /**
     * Holds the cursor read path hot for {@link #PROFILE_SECONDS} seconds per event while async-profiler
     * samples it, so the flamegraph shows only the read, not the write workload.  Attaches to this JVM
     * with the {@code asprof} binary; the JVM must run with {@code -Djdk.attach.allowAttachSelf=true}.
     * Captures an allocation flamegraph and a CPU flamegraph.  Does nothing when profiling is off.
     */
    private void profileReadWindow(ColumnFamilyStore cfs, long target, long rowsPerSweep) throws Throwable
    {
        if (PROFILE_SECONDS <= 0)
            return;

        DatabaseDescriptor.setCursorReadsEnabled(true);
        long pid = ProcessHandle.current().pid();
        String asprof = CassandraRelevantProperties.TEST_CURSOR2I_BURN_PROFILE_ASPROF.getString();
        String dir = CassandraRelevantProperties.TEST_CURSOR2I_BURN_PROFILE_DIR.getString();
        // "html" writes an interactive flamegraph; "collapsed" writes folded stacks for text analysis.
        String format = CassandraRelevantProperties.TEST_CURSOR2I_BURN_PROFILE_FORMAT.getString();
        String ext = format.equals("collapsed") ? "txt" : "html";
        java.io.File outDir = new java.io.File(dir);
        assertTrue("could not create flamegraph directory " + outDir, outDir.isDirectory() || outDir.mkdirs());

        for (String event : new String[]{ "alloc", "cpu" })
        {
            java.io.File out = new java.io.File(outDir, "cursor-read-100k-" + event + '.' + ext);
            logger.info("PROFILE {} window OPEN: pid={} seconds={} format={} target rows/sweep={} -> {}",
                        event, pid, PROFILE_SECONDS, format, rowsPerSweep, out.getAbsolutePath());
            Process p = new ProcessBuilder(asprof, "-e", event,
                                           "-d", String.valueOf(PROFILE_SECONDS),
                                           "-o", format,
                                           "-f", out.getAbsolutePath(),
                                           String.valueOf(pid))
                            .redirectErrorStream(true)
                            .start();

            long deadlineNanos = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(PROFILE_SECONDS + 10L);
            long sweeps = 0;
            while (p.isAlive() && System.nanoTime() < deadlineNanos)
            {
                drainScattered(cfs, target);
                sweeps++;
            }
            String asprofOut = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            boolean finished = p.waitFor(30L, java.util.concurrent.TimeUnit.SECONDS);
            if (!finished)
                p.destroyForcibly();
            logger.info("PROFILE {} window CLOSED: ran {} read sweeps; asprof said: {}", event, sweeps,
                        asprofOut.isEmpty() ? "(no output)" : asprofOut);
            assertTrue("async-profiler wrote no " + event + " flamegraph at " + out +
                       " (asprof: " + asprofOut + ')', out.isFile() && out.length() > 0);
        }
    }

    /**
     * Writes {@code partitions} partitions of {@code clusteringsPerPartition} rows each, flushing every
     * partition so the read crosses many sstables.  Every {@code matchStride}-th clustering carries the
     * indexed {@code target} value; the rows in between carry distinct filler values, so an index-backed
     * {@code WHERE v = target} gathers scattered clusterings with gap rows between them.
     */
    private long writeScatteredWorkload(ColumnFamilyStore cfs, int partitions, int clusteringsPerPartition,
                                        int matchStride, long target) throws Throwable
    {
        // Every row in a partition shares the partition key, so a single-partition UNLOGGED BATCH writes
        // them in one round trip; it flows through the memtable exactly like single inserts, so the
        // legacy index is maintained the same way.  Chunk the batch to stay under the batch-size limit.
        int batchRows = SCATTERED_WRITE_BATCH_ROWS;
        String table = formatQuery("%s");
        long written = 0;
        long filler = target + 1;
        for (int pk = 0; pk < partitions; pk++)
        {
            for (int ckBase = 0; ckBase < clusteringsPerPartition; ckBase += batchRows)
            {
                int chunk = Math.min(batchRows, clusteringsPerPartition - ckBase);
                StringBuilder batch = new StringBuilder("BEGIN UNLOGGED BATCH ");
                Object[] values = new Object[chunk * 4];
                for (int i = 0; i < chunk; i++)
                {
                    long ck = ckBase + i;
                    long v = (ck % matchStride == 0) ? target : filler++;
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

    /** Runs one {@code WHERE v = target} sweep and returns the number of rows returned. */
    private long drainScattered(ColumnFamilyStore cfs, long target) throws Throwable
    {
        long rowCount = 0;
        for (org.apache.cassandra.cql3.UntypedResultSet.Row r : execute("SELECT pk, ck FROM %s WHERE v = ?", target))
        {
            r.getLong("pk");
            rowCount++;
        }
        return rowCount;
    }

    /**
     * Runs one A/B measurement, interleaving the two read paths so background allocation cancels.
     *
     * <p>The old harness measured one before/after window spanning all sweeps of an arm, then the
     * other arm.  Two artefacts polluted the cursor arm and drowned a small read-path change:
     * background threads (compaction, gossip, the log follower) allocating inside the window, and
     * TLAB quantization.  This isolates the read three ways:
     *
     * <ul>
     *   <li>Per sweep, not per window: snapshot the per-thread counters around EACH single sweep, so
     *       a background burst in one sweep does not smear across the arm.  Allocation has a hard
     *       floor (the real read work); background threads only ADD, so each arm's representative
     *       value is the MIN per-sweep delta.</li>
     *   <li>Interleaved: measure one iterator sweep and one cursor sweep back-to-back per round, so
     *       the correlated background between adjacent sweeps cancels in the per-round paired delta;
     *       the reported delta is the MEDIAN paired delta.</li>
     *   <li>Thread intersection: count only threads present in BOTH snapshots of a sweep, so a pool
     *       thread that spawns or dies mid-sweep does not add or subtract a whole thread's counter.</li>
     * </ul>
     */
    private AbResult measureAb(ThrowingLongSupplier sweep, int warmup, int measured) throws Throwable
    {
        // warm both arms interleaved so JIT state is not charged to the measured window
        for (int i = 0; i < warmup; i++)
        {
            measureOneSweep(sweep, false);
            measureOneSweep(sweep, true);
        }
        System.gc();

        long[] iterator = new long[measured];
        long[] cursor = new long[measured];
        long[] paired = new long[measured];
        for (int r = 0; r < measured; r++)
        {
            iterator[r] = measureOneSweep(sweep, false);
            cursor[r] = measureOneSweep(sweep, true);
            paired[r] = cursor[r] - iterator[r];
        }
        return new AbResult(min(iterator), min(cursor), median(paired));
    }

    /** Bytes allocated by a single sweep on the given read path, counting only threads present in
     *  both the before and after per-thread snapshots. */
    private long measureOneSweep(ThrowingLongSupplier sweep, boolean cursor) throws Throwable
    {
        DatabaseDescriptor.setCursorReadsEnabled(cursor);
        Map<Long, Long> before = perThreadAllocated();
        sweep.getAsLong();
        Map<Long, Long> after = perThreadAllocated();
        long sum = 0;
        for (Map.Entry<Long, Long> e : after.entrySet())
        {
            Long was = before.get(e.getKey());
            if (was != null)
                sum += Math.max(0L, e.getValue() - was);
        }
        return sum;
    }

    /** Snapshot of every live thread's allocated-bytes counter, keyed by thread id. */
    private static Map<Long, Long> perThreadAllocated()
    {
        com.sun.management.ThreadMXBean threads =
            (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long[] ids = threads.getAllThreadIds();
        Map<Long, Long> snapshot = new HashMap<>(ids.length * 2);
        for (long id : ids)
        {
            long bytes = threads.getThreadAllocatedBytes(id);
            if (bytes >= 0)
                snapshot.put(id, bytes);
        }
        return snapshot;
    }

    private static long min(long[] xs)
    {
        long m = Long.MAX_VALUE;
        for (long x : xs)
            m = Math.min(m, x);
        return m;
    }

    private static long median(long[] xs)
    {
        long[] sorted = xs.clone();
        Arrays.sort(sorted);
        int n = sorted.length;
        if (n == 0)
            return 0;
        return n % 2 == 1 ? sorted[n / 2] : (sorted[n / 2 - 1] + sorted[n / 2]) / 2;
    }

    /** Result of an A/B: each arm's per-sweep floor and the median interleaved paired delta. */
    private static final class AbResult
    {
        final long iteratorFloor;
        final long cursorFloor;
        final long pairedDeltaMedian;

        AbResult(long iteratorFloor, long cursorFloor, long pairedDeltaMedian)
        {
            this.iteratorFloor = iteratorFloor;
            this.cursorFloor = cursorFloor;
            this.pairedDeltaMedian = pairedDeltaMedian;
        }
    }

    @FunctionalInterface
    private interface ThrowingLongSupplier
    {
        long getAsLong() throws Throwable;
    }

    /** Runs one sampled-SELECT sweep and returns the total number of rows returned. */
    private long drainSampledSelects(ColumnFamilyStore cfs) throws Throwable
    {
        long rowCount = 0;
        for (long value : sampleValues())
            for (org.apache.cassandra.cql3.UntypedResultSet.Row r : execute("SELECT pk, ck FROM %s WHERE v = ?", value))
            {
                r.getLong("pk");
                rowCount++;
            }
        return rowCount;
    }

    // ---- fixture ------------------------------------------------------------------------------

    /** BTI + UnifiedCompactionStrategy + off-heap trie memtable + a legacy index on a regular column. */
    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v bigint, w bigint, PRIMARY KEY (pk, ck)) " +
                    "WITH compaction = {'class':'UnifiedCompactionStrategy'} " +
                    "AND memtable = 'trie' " +
                    "AND gc_grace_seconds = 864000");
        createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");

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
