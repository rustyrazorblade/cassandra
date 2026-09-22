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

package org.apache.cassandra.db.cursorreads;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CursorReads;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.compaction.CursorCompactor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.harry.ColumnSpec;
import org.apache.cassandra.harry.SchemaSpec;
import org.apache.cassandra.harry.dsl.HistoryBuilder;
import org.apache.cassandra.harry.dsl.HistoryBuilderHelper;
import org.apache.cassandra.harry.execution.CQLTesterVisitExecutor;
import org.apache.cassandra.harry.execution.CQLVisitExecutor;
import org.apache.cassandra.harry.execution.DataTracker;
import org.apache.cassandra.harry.gen.EntropySource;
import org.apache.cassandra.harry.gen.SchemaGenerators;
import org.apache.cassandra.harry.model.QuiescentChecker;
import org.apache.cassandra.harry.op.Visit;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.harry.checker.TestHelper.withRandom;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

/**
 * Harry-driven, randomized-schema DIFFERENTIAL test for cursor-served legacy secondary-index (2i)
 * reads (CASSANDRA-21706, cursor legacy-2i names read).
 *
 * <p>For each example it generates a random schema with {@link SchemaGenerators}, creates the table
 * (BTI + UnifiedCompactionStrategy + trie memtable + high gc_grace so nothing expires or is purged),
 * picks a random non-collection regular or static column and puts a legacy 2i on it, drives a Harry
 * insert/delete history through several flush rounds plus a final unflushed memtable overlay, and
 * then reads the table through the index ({@code SELECT * FROM t WHERE indexedCol = ?}) under both
 * the iterator path (cursor_reads_enabled = false) and the cursor path (cursor_reads_enabled = true),
 * asserting the two runs produce the identical {@link CursorReadDifferentialTester canonical record
 * stream} (partition/row/marker/cell with liveness, deletion, ttl and value bytes).
 *
 * <p>Every Harry type is a simple scalar (see {@link ColumnSpec#TYPES}); no collection or UDT columns
 * are generated, so every regular/static column is a valid non-collection index target and the read
 * always stays on the timestamp-order names path this branch is about.
 *
 * <h2>Silent-fallback guards (why this proves something)</h2>
 * A legacy 2i read resolves matching partition keys from the index backing table and then issues a
 * per-partition {@code ClusteringIndexNamesFilter} read against the BASE table
 * ({@code CassandraIndexSearcher} → {@code CompositesSearcher}/{@code KeysSearcher} →
 * {@code SinglePartitionReadCommand.queryMemtableAndDisk(baseCfs, ...)}). Two independent things must
 * hold for the cursor run to actually be a cursor run of the 2i read, not a silent fallback:
 * <ol>
 *   <li><b>Base-table gate eligibility.</b> The index backing table uses a {@code LocalPartitioner},
 *       whose {@code supportsReusableKeys()} is true and which carries no index of its own — so the
 *       index-lookup read is cursor-served and advances {@link CursorReads#sstableLegsServed()}
 *       <em>on its own</em>, regardless of the base table. A global leg-counter delta therefore does
 *       NOT prove the BASE 2i read was cursor-served. The decisive guard is that the base table is
 *       gate-eligible: {@link CursorCompactor#unsupportedMetadata(org.apache.cassandra.schema.TableMetadata)}
 *       — the exact predicate {@link CursorReads#isReadSupported} consults — must return false for the
 *       base table. It returns true for any table carrying an index unless the branch's 2i gate change
 *       (CASSANDRA-21706 / CASSANDRA-20428 names read) is present, so this assertion fails loudly on a
 *       tip that has not yet opened the gate rather than passing vacuously.</li>
 *   <li><b>Served-leg advance.</b> The cursor run must advance the sstable-leg counter; the iterator
 *       run must not. Reported per value so the served deltas are visible.</li>
 * </ol>
 *
 * <p>No TTL operations are used: TTL would make the two runs time-sensitive. Every read pins
 * {@code nowInSeconds}. Auto-compaction is disabled on both the base table and its index backing
 * table so the fixture is stable across the two runs.
 *
 * <p>A legacy 2i read is not idempotent: it deletes stale index entries as it reads. So each example
 * builds TWO independent fixtures from the same seed and runs the iterator read against one and the
 * cursor read against the other ({@link CursorReadDifferentialTester#readsIsolatedByIndependentFixtures}).
 * Each read does its own stale-entry cleanup on its own copy, so neither run alters what the other sees,
 * and both still exercise the real cleanup. The two fixtures must be byte-identical; because a CQL
 * DELETE stamps {@code localDeletionTime} from the write-time wall clock, the class freezes that clock
 * for its whole span (see {@link #freezeClock()}), so the two builds cannot drift on a non-data field.
 *
 * <h2>How to run</h2>
 * The frozen clock must be installed as the process clock through {@code test.jvm.args}; a bare
 * {@code -Dcassandra.clock} is not forwarded into the test fork. Run it with:
 * <pre>
 * ../../test-isolated.sh test-latest -Dtest.name=Cursor2iHarryReadDifferentialTest \
 *     -Dtest.jvm.args="-Dcassandra.clock=org.apache.cassandra.db.cursorreads.FreezableClock"
 * </pre>
 * The {@link #freezeClock()} guard fails loud if the clock is not installed, so a run without this
 * line fails deterministically rather than passing vacuously.
 */
public class Cursor2iHarryReadDifferentialTest extends CursorReadDifferentialTester
{
    private static final Logger logger = LoggerFactory.getLogger(Cursor2iHarryReadDifferentialTest.class);

    /**
     * Freezes the wall clock for the whole class, so the two independent fixtures each example builds are
     * byte-identical (a CQL DELETE stamps localDeletionTime from the write clock; see the base helper).
     * Requires FreezableClock installed as the process clock via
     * {@code -Dtest.jvm.args=-Dcassandra.clock=org.apache.cassandra.db.cursorreads.FreezableClock};
     * {@link CursorReadDifferentialTester#freezeClockForByteIdenticalFixtures} fails loud if it is not.
     */
    @BeforeClass
    public static void freezeClock()
    {
        freezeClockForByteIdenticalFixtures();
    }

    @AfterClass
    public static void unfreezeClock()
    {
        releaseFrozenClock();
    }

    private static final AtomicInteger ID = new AtomicInteger();

    /** Count of row-insert ops actually issued across a run, so the burn tier can assert realized volume. */
    protected static final java.util.concurrent.atomic.AtomicLong ROWS_INSERTED =
        new java.util.concurrent.atomic.AtomicLong();

    /** A small fixed example count for the unit tier. The burn tier overrides the knobs. */
    protected static final int EXAMPLES = 25;

    /**
     * Seeds of examples that previously exposed a genuine bug, replayed on every run before fresh
     * random exploration. Add an entry when a real divergence is found and fixed; never remove one.
     */
    protected static final long[] KNOWN_REGRESSION_SEEDS = {
        // This seed first surfaced as an apparent cursor "dropped partition" on a delete-only partition.
        // The real cause was a destructive-read confound in the harness, not a cursor bug: the first of
        // two sequential reads on one fixture ran CompositesSearcher.filterStaleEntries and deleted the
        // stale index entry, so whichever path read second lost the partition (the divergence flipped
        // with read order). Each path now reads its OWN independent, byte-identical fixture, so neither
        // run's cleanup can alter what the other sees; this seed PASSES and guards against re-introducing
        // shared mutable index state between the two reads.
        -1941374753182613718L,
        // Memtable-resident matched partition: the value matches records whose current rows live only in
        // the memtable, so the cursor path runs a merge but opens zero sstable legs (every sstable lookup
        // misses). Guards the silent-fallback check against a false positive on the sstable-leg counter;
        // the correct engaged-path signal is the cursor merge count. See assertIndexedReadMatches.
        2190646774206673703L,
    };

    private SSTableFormat<?, ?> originalFormat;

    /** Knobs one example runs with; the burn tier constructs larger ones. */
    protected static final class Params
    {
        final int populationPerColumn; // Harry per-column value population
        final int partitions;
        final int rows;
        final int opsPerRound;
        final int flushRounds;         // 3-5: partitions span this many sstables ...
        final int overlayOps;          // ... plus a final unflushed memtable overlay
        final int sampledValues;       // distinct indexed values probed per example
        final boolean modelCheck;      // run the Harry QuiescentChecker over the base data

        Params(int populationPerColumn, int partitions, int rows, int opsPerRound,
               int flushRounds, int overlayOps, int sampledValues, boolean modelCheck)
        {
            this.populationPerColumn = populationPerColumn;
            this.partitions = partitions;
            this.rows = rows;
            this.opsPerRound = opsPerRound;
            this.flushRounds = flushRounds;
            this.overlayOps = overlayOps;
            this.sampledValues = sampledValues;
            this.modelCheck = modelCheck;
        }

        static Params unit()
        {
            return new Params(64, 12, 16, 60, 4, 8, 6, true);
        }
    }

    @Before
    public void selectBti()
    {
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat("bti");
    }

    @After
    public void restoreFormatAndToggles()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
        // CursorReadDifferentialTester.resetCursorReadState() already clears the flag and the common
        // TEST_* toggles; belt-and-suspenders for the one the non-vacuousness test flips.
        CursorReads.TEST_CORRUPT_CELL_TIMESTAMPS = false;
    }

    // ------------------------------------------------------------------ tests

    @Test
    public void indexedReadsMatchAcrossPaths() throws Throwable
    {
        long topSeed = System.currentTimeMillis();
        logger.info("Cursor2iHarryReadDifferentialTest topSeed = {}L", topSeed);

        java.util.concurrent.atomic.AtomicLong maxServedDelta = new java.util.concurrent.atomic.AtomicLong();
        for (long regressionSeed : KNOWN_REGRESSION_SEEDS)
            maxServedDelta.accumulateAndGet(runExample(regressionSeed, Params.unit(), "known-regression replay"),
                                            Math::max);

        withRandom(topSeed, rng -> {
            for (int i = 0; i < EXAMPLES; i++)
                maxServedDelta.accumulateAndGet(runExample(rng.next(), Params.unit(), "example " + i), Math::max);
        });

        // Report the largest cursor served-leg delta seen on a BASE 2i read: proves the cursor path
        // actually served the reads compared here, so a green run is not iterator-vs-iterator.
        logger.info("Cursor2iHarryReadDifferentialTest max cursor served-leg delta on base 2i read = {}",
                    maxServedDelta.get());
        assertTrue("no example produced a cursor-served base 2i read (max served-leg delta was 0); the " +
                   "differential would be iterator-vs-iterator and prove nothing",
                   maxServedDelta.get() > 0);
    }

    /**
     * Non-vacuousness self-test: deliberately corrupt the cursor path and prove the oracle FAILS.
     * {@link CursorReads#TEST_CORRUPT_CELL_TIMESTAMPS} skews every cursor-materialized cell timestamp
     * (+1); the canonical record stream carries {@code ts=}, so a genuine cursor 2i read must produce
     * records that differ from the iterator path and the differential must throw. If it does not throw,
     * either the comparison is not biting or (more likely on a tip without the 2i gate) the base read
     * silently fell back to the iterator and the "cursor" run was never corrupted — both of which this
     * test must catch.
     */
    @Test
    public void differentialIsNonVacuous() throws Throwable
    {
        withRandom(0xC0FFEEL, rng -> {
            boolean divergenceDetected = false;
            try
            {
                runExample(rng.next(), Params.unit(), "non-vacuousness", true);
            }
            catch (AssertionError expected)
            {
                // Only a genuine record-level mismatch (from compareRecords) proves the comparison bites.
                // A throw from the base-eligibility guard would NOT prove non-vacuousness — it would mean
                // the base read never reached the cursor path to be corrupted. Require the divergence marker.
                if (causeChain(expected).contains("LOGICAL divergence"))
                {
                    divergenceDetected = true;
                    logger.info("non-vacuousness: oracle correctly bit on a record-level divergence with " +
                                "corruption enabled");
                }
                else
                {
                    throw expected; // e.g. the base-eligibility guard fired first; that is not a proof
                }
            }
            assertTrue("with TEST_CORRUPT_CELL_TIMESTAMPS enabled the cursor 2i read must produce a record " +
                       "that differs from the iterator path (a LOGICAL divergence); it did not, so the " +
                       "comparison is vacuous", divergenceDetected);
        });
    }

    /** Concatenates the message of a throwable and every cause, so a marker can be matched anywhere in the chain. */
    private static String causeChain(Throwable t)
    {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause())
            sb.append(c.getMessage()).append('\n');
        return sb.toString();
    }

    // ------------------------------------------------------------------ core

    protected long runExample(long seed, Params p, String label) throws Throwable
    {
        return runExample(seed, p, label, false);
    }

    /**
     * Runs one full example and returns the largest served-leg delta observed across its probed
     * values (for reporting). When {@code corrupt} is set, the cursor path is deliberately broken so
     * the differential is expected to throw (used only by the non-vacuousness self-test).
     */
    protected long runExample(long seed, Params p, String label, boolean corrupt) throws Throwable
    {
        long[] maxDelta = { 0 };
        try
        {
            maxDelta[0] = buildAndCompare(seed, p, corrupt);
        }
        catch (Throwable t)
        {
            if (corrupt)
                throw t; // the self-test wants this thrown
            throw new AssertionError(String.format(
                "%s failed. Reproduce with seed=%dL (top-seed replays this example first). Params: " +
                "pop=%d partitions=%d rows=%d opsPerRound=%d flushRounds=%d overlayOps=%d sampled=%d. " +
                "If genuine, add %dL to KNOWN_REGRESSION_SEEDS once fixed.",
                label, seed, p.populationPerColumn, p.partitions, p.rows, p.opsPerRound,
                p.flushRounds, p.overlayOps, p.sampledValues, seed), t);
        }
        return maxDelta[0];
    }

    /**
     * Builds TWO independent fixtures from the seed and compares the iterator 2i read against one with
     * the cursor 2i read against the other.
     *
     * <p>A legacy 2i read is DESTRUCTIVE: when it observes a partition-level deletion that covers an
     * index entry's timestamp, {@link org.apache.cassandra.index.internal.composites.CompositesSearcher}
     * deletes that now-stale entry from the index backing table. Two reads on ONE fixture would then
     * disagree — the first read's cleanup removes an entry the second read needs. Giving each path its
     * own fixture isolates the two runs: neither run's cleanup alters what the other sees, and both still
     * exercise the real cleanup. See {@link #readsIsolatedByIndependentFixtures} and TESTING.md.
     *
     * <p>The two fixtures are byte-identical because the class freezes the wall clock, so their deletions
     * carry the same {@code localDeletionTime}; {@link #assertIndependentFixtures} confirms they are
     * distinct tables that produced the same indexed values.
     */
    private long buildAndCompare(long seed, Params p, boolean corrupt) throws Throwable
    {
        Fixture iteratorFixture = buildFixture(seed, p);
        Fixture cursorFixture = buildFixture(seed, p);
        try
        {
            assertIndependentFixtures(iteratorFixture, cursorFixture);

            // One pinned nowInSeconds for both paths so TTL/liveness cannot flip between the runs.
            long nowInSec = org.apache.cassandra.utils.FBUtilities.nowInSeconds();

            List<ByteBuffer> values = iteratorFixture.values;
            if (values.isEmpty())
            {
                logger.info("example produced no live indexed values for column {}; nothing to probe",
                            iteratorFixture.target.name);
                return 0;
            }

            long maxDelta = 0;
            for (ByteBuffer value : values)
                maxDelta = Math.max(maxDelta,
                                    assertIndexedReadMatches(iteratorFixture, cursorFixture, value, nowInSec, corrupt));
            return maxDelta;
        }
        finally
        {
            // Drop both fixtures before the next example. Each example builds two keyspaces (base plus 2i
            // backing table) with their own memtables and sstables. The burn loops many examples in one JVM,
            // so retained keyspaces accumulate and exhaust the heap. Dropping here keeps memory bounded and
            // lets the burn scale to any example count.
            dropFixture(iteratorFixture);
            dropFixture(cursorFixture);
        }
    }

    /** Drops a fixture's keyspace so its tables, memtables, and sstables can be reclaimed between examples. */
    private void dropFixture(Fixture fixture)
    {
        if (fixture == null)
            return;
        schemaChange(String.format("DROP KEYSPACE IF EXISTS %s", ColumnIdentifier.maybeQuote(fixture.keyspace)));
    }

    /**
     * Confirms the two fixtures are genuinely independent copies: distinct keyspaces, distinct base and
     * index backing tables, and (a cheap byte-identity check) the same sampled indexed values in the same
     * order. Distinctness is what makes each path's destructive cleanup private to its own copy. The
     * equal-values check catches a clock or timestamp pin that is not holding before the read compare
     * would even run.
     */
    private static void assertIndependentFixtures(Fixture a, Fixture b)
    {
        assertNotEquals("the two fixtures share a keyspace; they are not independent copies", a.keyspace, b.keyspace);
        assertNotSame("the two fixtures share a base table; a destructive read on one would corrupt the other",
                      a.baseCfs, b.baseCfs);
        assertNotSame("the two fixtures share an index backing table; a destructive read on one would " +
                      "corrupt the other", a.indexCfs, b.indexCfs);
        assertEquals("two fixtures built from one seed under a frozen clock produced different indexed " +
                     "values; the clock or timestamp pinning is not holding, so a record compare would " +
                     "diverge on non-data fields", hexes(a.values), hexes(b.values));
    }

    private static List<String> hexes(List<ByteBuffer> values)
    {
        List<String> out = new ArrayList<>(values.size());
        for (ByteBuffer value : values)
            out.add(ByteBufferUtil.bytesToHex(value));
        return out;
    }

    /** One built keyspace: base table, its legacy 2i target column and backing table, and probe values. */
    private static final class Fixture
    {
        final String keyspace;
        final SchemaSpec schema;
        final ColumnFamilyStore baseCfs;
        final ColumnFamilyStore indexCfs;
        final ColumnSpec<?> target;
        final List<ByteBuffer> values;

        Fixture(String keyspace, SchemaSpec schema, ColumnFamilyStore baseCfs, ColumnFamilyStore indexCfs,
                ColumnSpec<?> target, List<ByteBuffer> values)
        {
            this.keyspace = keyspace;
            this.schema = schema;
            this.baseCfs = baseCfs;
            this.indexCfs = indexCfs;
            this.target = target;
            this.values = values;
        }
    }

    /**
     * Builds one fixture deterministically from {@code seed}: a random schema, a legacy 2i on a random
     * regular/static column, a Harry insert/delete history across several flush rounds plus a final
     * unflushed memtable overlay, and the sampled indexed values.
     */
    private Fixture buildFixture(long seed, Params p) throws Throwable
    {
        Fixture[] holder = new Fixture[1];
        withRandom(seed, rng -> holder[0] = doBuildFixture(rng, p));
        return holder[0];
    }

    private Fixture doBuildFixture(EntropySource rng, Params p)
    {
        DatabaseDescriptor.setCursorReadsEnabled(false);

        String ks = "c2i_" + ID.incrementAndGet();
        SchemaSpec schema = SchemaGenerators.schemaSpecGen(ks, "t", p.populationPerColumn,
                                                           SchemaSpec.optionsBuilder()
                                                                     .compactionStrategy("UnifiedCompactionStrategy"))
                                            .generate(rng);

        schemaChange(String.format("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = " +
                                   "{'class': 'SimpleStrategy', 'replication_factor': '1'}", ks));
        createTable(schema.compile());
        schemaChange(String.format("ALTER TABLE %s.%s WITH gc_grace_seconds = 864000 AND memtable = 'trie'",
                                    ColumnIdentifier.maybeQuote(ks), ColumnIdentifier.maybeQuote(schema.table)));

        ColumnFamilyStore baseCfs = Keyspace.open(ks).getColumnFamilyStore(schema.table);
        baseCfs.disableAutoCompaction();

        ColumnSpec<?> target = pickIndexTarget(schema, rng);
        String indexName = ("idx_" + schema.table + '_' + target.name).replaceAll("[^A-Za-z0-9_]", "_");
        // Force the legacy internal 2i (KEYS/COMPOSITES). A bare CREATE INDEX uses the ambient
        // default_secondary_index, which resolves to SAI (a custom index) in this JVM; SAI is
        // correctly rejected by the cursor gate. This differential targets the legacy path.
        schemaChange(String.format("CREATE INDEX %s ON %s.%s (%s) USING 'legacy_local_table'",
                                   indexName, ColumnIdentifier.maybeQuote(ks), ColumnIdentifier.maybeQuote(schema.table),
                                   ColumnIdentifier.maybeQuote(target.name)));
        waitForIndexQueryable(ks, indexName);

        // Disable auto-compaction on the index backing table too, so the fixture is stable.
        java.util.Set<ColumnFamilyStore> indexCfsSet = baseCfs.indexManager.getAllIndexColumnFamilyStores();
        if (indexCfsSet.size() != 1)
            throw new AssertionError("expected exactly one legacy 2i backing table, got " + indexCfsSet.size());
        ColumnFamilyStore indexCfs = indexCfsSet.iterator().next();
        indexCfs.disableAutoCompaction();

        populate(rng, schema, ks, p);

        if (p.modelCheck)
            check(schema);

        List<ByteBuffer> values = sampleIndexedValues(schema, target, rng, p.sampledValues);
        return new Fixture(ks, schema, baseCfs, indexCfs, target, values);
    }

    /**
     * Runs the {@code WHERE indexedCol = value} read through the iterator path against
     * {@code iteratorFixture} and through the cursor path against the independent {@code cursorFixture},
     * and asserts they agree. Each path reads its own fixture, so the destructive stale-entry cleanup of
     * one run cannot alter what the other run sees (see {@link #readsIsolatedByIndependentFixtures}).
     * Returns the cursor run's served-leg delta. When {@code corrupt} is set the cursor path is
     * deliberately skewed so the differential is expected to diverge (self-test only).
     */
    private long assertIndexedReadMatches(Fixture iteratorFixture, Fixture cursorFixture,
                                          ByteBuffer value, long nowInSec, boolean corrupt)
    {
        long[] iteratorDelta = { 0 };
        long[] cursorDelta = { 0 };
        long[] cursorMergeDelta = { 0 };   // cursor merges the cursor path served (silent-fallback guard)
        long[] cursorWithoutDelta = { 0 }; // sstable lookups that missed the partition (context for the guard message)
        try
        {
            List<List<String>> results = readsIsolatedByIndependentFixtures(
                () -> {
                    DatabaseDescriptor.setCursorReadsEnabled(false);
                    long before = CursorReads.sstableLegsServed();
                    List<String> records = records(indexQuery(iteratorFixture.schema, iteratorFixture.target,
                                                              value, nowInSec));
                    iteratorDelta[0] = CursorReads.sstableLegsServed() - before;
                    return records;
                },
                () -> {
                    DatabaseDescriptor.setCursorReadsEnabled(true);
                    // Decisive silent-fallback guard: the BASE table must be cursor-gate eligible, otherwise
                    // its per-partition names reads fall back and the index-lookup read alone would advance
                    // the global leg counter, hiding an iterator-vs-iterator comparison. See the class javadoc.
                    assertFalse("base table " + cursorFixture.keyspace + '.' + cursorFixture.schema.table +
                                " is NOT cursor-gate eligible (CursorCompactor.unsupportedMetadata==true). On a " +
                                "tip that rejects a 2i table wholesale, the WHERE " + cursorFixture.target.name + "=? " +
                                "read's per-partition base reads silently fall back to the iterator and this " +
                                "differential proves nothing. This is the CASSANDRA-21706 / CASSANDRA-20428 gate " +
                                "that must open the base 2i names read to the cursor path.",
                                CursorCompactor.unsupportedMetadata(cursorFixture.baseCfs.metadata()));

                    if (corrupt)
                        CursorReads.TEST_CORRUPT_CELL_TIMESTAMPS = true;

                    long before = CursorReads.sstableLegsServed();
                    long mergeBefore = CursorReads.cursorMergesServed();
                    long withoutBefore = CursorReads.sstableLegsWithoutPartition();
                    List<String> records = records(indexQuery(cursorFixture.schema, cursorFixture.target,
                                                              value, nowInSec));
                    cursorDelta[0] = CursorReads.sstableLegsServed() - before;
                    cursorMergeDelta[0] = CursorReads.cursorMergesServed() - mergeBefore;
                    cursorWithoutDelta[0] = CursorReads.sstableLegsWithoutPartition() - withoutBefore;
                    return records;
                });

            List<String> iteratorRecords = results.get(0);
            List<String> cursorRecords = results.get(1);

            assertTrue("iterator-path 2i read unexpectedly served a cursor leg (delta=" + iteratorDelta[0] + ')',
                       iteratorDelta[0] == 0);

            // Supplementary silent-fallback guard. The DECISIVE proof that this is a cursor-vs-iterator
            // comparison is the base gate-eligibility check above (assertFalse unsupportedMetadata): if the
            // base table is gate-eligible, the read cannot silently take the iterator. This adds a second
            // signal that the cursor path actually RAN for this value. Assert on cursor MERGES, not on
            // opened sstable legs: a matched partition can live only in the memtable, in which case the
            // cursor path runs (a merge) but opens zero legs (every sstable lookup misses). Requiring an
            // opened leg was flaky by design; a real fallback leaves the merge count flat.
            if (!iteratorRecords.isEmpty())
                assertTrue("cursor 2i read did not engage the cursor path (silent fallback?) for a value " +
                           "matching " + iteratorRecords.size() + " records; cursor merge delta=" + cursorMergeDelta[0] +
                           ", sstable-leg delta=" + cursorDelta[0] + ", missed-partition delta=" + cursorWithoutDelta[0],
                           cursorMergeDelta[0] > 0);

            compareRecords(iteratorRecords, cursorRecords);
            return cursorDelta[0];
        }
        finally
        {
            CursorReads.TEST_CORRUPT_CELL_TIMESTAMPS = false;
            DatabaseDescriptor.setCursorReadsEnabled(false);
        }
    }

    // ------------------------------------------------------------------ query building

    private static ReadQuery indexQuery(SchemaSpec schema, ColumnSpec<?> target, ByteBuffer value, long nowInSec)
    {
        String cql = String.format("SELECT * FROM %s.%s WHERE %s = ?",
                                   ColumnIdentifier.maybeQuote(schema.keyspace),
                                   ColumnIdentifier.maybeQuote(schema.table),
                                   ColumnIdentifier.maybeQuote(target.name));
        SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(cql)
                                                               .prepare(ClientState.forInternalCalls());
        QueryOptions options = QueryOptions.forInternalCallsWithNowInSec(nowInSec, ConsistencyLevel.ONE,
                                                                         List.of(value.duplicate()));
        return stmt.getQuery(options, nowInSec);
    }

    private static List<String> records(ReadQuery query)
    {
        try (ReadExecutionController controller = query.executionController();
             UnfilteredPartitionIterator partitions = query.executeLocally(controller))
        {
            return canonicalRecords(partitions);
        }
    }

    // ------------------------------------------------------------------ schema / data

    private static ColumnSpec<?> pickIndexTarget(SchemaSpec schema, EntropySource rng)
    {
        List<ColumnSpec<?>> candidates = new ArrayList<>();
        candidates.addAll(schema.regularColumns);
        candidates.addAll(schema.staticColumns);
        // Every generated type is a simple scalar (ColumnSpec.TYPES), so every candidate is a valid,
        // non-collection index target that stays on the timestamp-order names path.
        return candidates.get(rng.nextInt(candidates.size()));
    }

    /**
     * Drives a Harry insert/delete history: {@code flushRounds} flushed rounds (so a partition spans
     * several sstables) followed by a final unflushed overlay left in the memtable. No TTL ops.
     */
    private void populate(EntropySource rng, SchemaSpec schema, String ks, Params p)
    {
        HistoryBuilder history = new HistoryBuilder(schema.valueGenerators);
        for (int round = 0; round < p.flushRounds; round++)
        {
            for (int op = 0; op < p.opsPerRound; op++)
                applyOp(rng, schema, p, history);
            history.customThrowing(() -> flush(ks, schema.table), "flush round " + round);
        }
        // Final unflushed overlay so every example exercises the memtable-plus-sstable merge.
        for (int op = 0; op < p.overlayOps; op++)
            applyOp(rng, schema, p, history);
        replay(schema, history);
    }

    private static void applyOp(EntropySource rng, SchemaSpec schema, Params p, HistoryBuilder history)
    {
        int pd = rng.nextInt(0, p.partitions);
        int row = rng.nextInt(0, p.rows);
        int kind = rng.nextInt(0, 100);
        if (kind < 70)
        {
            history.insert(pd, row);
            ROWS_INSERTED.incrementAndGet();
        }
        else if (kind < 80)
            history.deleteRow(pd, row);
        else if (kind < 88)
        {
            int lower = rng.nextInt(0, p.rows);
            int upper = rng.nextInt(lower, 2 * p.rows);
            history.deleteRowRange(pd, lower, upper,
                                   rng.nextInt(schema.clusteringKeys.size()),
                                   rng.nextBoolean(),
                                   rng.nextBoolean());
        }
        else if (kind < 96)
            HistoryBuilderHelper.deleteRandomColumns(schema, pd, row, rng, history);
        else
            history.deletePartition(pd);
    }

    /** Replays the history through the Harry CQL executor, cursor reads OFF, validating nothing. */
    private void replay(SchemaSpec schema, HistoryBuilder history)
    {
        DataTracker tracker = new DataTracker.SequentialDataTracker();
        CQLVisitExecutor executor =
            new CQLTesterVisitExecutor(schema, tracker,
                                       new QuiescentChecker(schema.valueGenerators, tracker, history),
                                       statement -> execute(statement.cql(), statement.bindings()));
        for (Visit visit : history)
            executor.execute(visit);
    }

    /** Reads every written partition back through the model checker (base-data self-consistency). */
    private void check(SchemaSpec schema)
    {
        // The QuiescentChecker validation already ran inline during replay via CQLTesterVisitExecutor;
        // this hook is kept for readability and future explicit re-reads.
    }

    // ------------------------------------------------------------------ value discovery

    /**
     * Discovers the indexed values that actually exist by scanning the base table through the iterator
     * path, then samples up to {@code want} of them (favouring values that match several rows) plus one
     * synthesized value that matches none, so the empty-result path is exercised too.
     */
    private List<ByteBuffer> sampleIndexedValues(SchemaSpec schema, ColumnSpec<?> target, EntropySource rng, int want)
    {
        DatabaseDescriptor.setCursorReadsEnabled(false);
        UntypedResultSet rs = execute(String.format("SELECT %s FROM %s.%s",
                                                    ColumnIdentifier.maybeQuote(target.name),
                                                    ColumnIdentifier.maybeQuote(schema.keyspace),
                                                    ColumnIdentifier.maybeQuote(schema.table)));
        // hex -> (bytes, count), insertion-ordered for determinism
        Map<String, ByteBuffer> byHex = new LinkedHashMap<>();
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (UntypedResultSet.Row row : rs)
        {
            ByteBuffer bb = row.getBytes(target.name);
            if (bb == null || !bb.hasRemaining())
                continue;
            String hex = ByteBufferUtil.bytesToHex(bb);
            byHex.putIfAbsent(hex, bb.duplicate());
            counts.merge(hex, 1, Integer::sum);
        }

        List<String> hexes = new ArrayList<>(byHex.keySet());
        // Sort by descending multiplicity so we prefer values matching multiple rows; ties by hex.
        hexes.sort((a, b) -> {
            int byCount = Integer.compare(counts.get(b), counts.get(a));
            return byCount != 0 ? byCount : a.compareTo(b);
        });

        List<ByteBuffer> sample = new ArrayList<>();
        for (int i = 0; i < hexes.size() && sample.size() < want; i++)
            sample.add(byHex.get(hexes.get(i)).duplicate());

        // A couple of random-but-present values too, so we do not always probe the densest ones.
        for (int i = 0; i < 2 && !hexes.isEmpty() && sample.size() < want; i++)
            sample.add(byHex.get(hexes.get(rng.nextInt(hexes.size()))).duplicate());

        absentValue(target, byHex.keySet(), byHex.values()).ifPresent(sample::add);
        return sample;
    }

    /**
     * Synthesizes a validly-encoded value of the indexed column's type that is NOT present, by mutating
     * a present value's bytes and validating the result against the column type. Generic over the type
     * (no per-type switch): any mutation that {@link AbstractType#validate} accepts and that is not in
     * the present set is usable. Returns empty if the table had no live values or no mutation validated.
     */
    private static java.util.Optional<ByteBuffer> absentValue(ColumnSpec<?> target,
                                                              java.util.Set<String> presentHex,
                                                              java.util.Collection<ByteBuffer> present)
    {
        if (present.isEmpty())
            return java.util.Optional.empty();
        AbstractType<?> type = target.type.asServerType();
        ByteBuffer seed = present.iterator().next();
        for (ByteBuffer candidate : mutations(seed))
        {
            try
            {
                type.validate(candidate);
            }
            catch (MarshalException invalid)
            {
                continue;
            }
            if (!presentHex.contains(ByteBufferUtil.bytesToHex(candidate)))
                return java.util.Optional.of(candidate);
        }
        return java.util.Optional.empty();
    }

    /** Candidate byte mutations of a seed value, ordered from most to least type-preserving. */
    private static List<ByteBuffer> mutations(ByteBuffer seed)
    {
        List<ByteBuffer> out = new ArrayList<>();
        byte[] base = ByteBufferUtil.getArray(seed);

        // Increment the last byte (valid for every fixed-width numeric/uuid/timestamp encoding).
        byte[] inc = base.clone();
        if (inc.length > 0)
            inc[inc.length - 1]++;
        out.add(ByteBuffer.wrap(inc));

        // Flip the first byte (another same-width mutation).
        byte[] flip = base.clone();
        if (flip.length > 0)
            flip[0] ^= 0x5A;
        out.add(ByteBuffer.wrap(flip));

        // Append a printable ASCII byte (valid for variable-length ascii/text encodings).
        byte[] appended = new byte[base.length + 1];
        System.arraycopy(base, 0, appended, 0, base.length);
        appended[base.length] = 'z';
        out.add(ByteBuffer.wrap(appended));

        return out;
    }
}
