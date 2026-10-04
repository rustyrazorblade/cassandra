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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.CompactionPipelineCounts;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.internal.CassandraIndex;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

/**
 * A seeded, randomized differential test for legacy 2i on the cursor compaction path.  Each round
 * builds a random legacy-2i schema and a random sequence of mutations across several partitions and
 * clusterings, flushes them into several overlapping sstables, then major-compacts the identical
 * fixture on the iterator path and on the cursor path.  It asserts the two index CFSs are equal and
 * that every index-backed SELECT returns the same rows.
 *
 * <p>The seed is fixed for reproducibility.  A failure prints the round seed so the exact case can be
 * replayed.  TTL mutations are excluded here to keep the run within the unit-test time budget; TTL
 * expiry has dedicated deterministic coverage in {@link Cursor2iDifferentialTest}.
 */
public class Cursor2iRandomizedDifferentialTest extends CQLTester
{
    private static final long BASE_SEED = 0xCAFEBABEL;
    private static final int ROUNDS = 100;

    // small pools so index-key collisions, timestamp ties and repeated keys occur often
    private static final int[] VALUE_POOL = { 10, 20, 30, 40 };
    private static final int[] K_POOL = { 1, 2, 3 };
    private static final int[] C_POOL = { 1, 2, 3 };
    private static final int[] PK1_POOL = { 1, 2 };
    private static final int[] PK2_POOL = { 1, 2, 3 };

    private boolean cursorCompactionWasEnabled;
    private String selectedFormatWas;
    private String defaultSecondaryIndexWas;

    @Before
    public void selectBtiAndSnapshot()
    {
        cursorCompactionWasEnabled = DatabaseDescriptor.cursorCompactionEnabled();
        selectedFormatWas = DatabaseDescriptor.getSelectedSSTableFormat().name();
        DatabaseDescriptor.setSelectedSSTableFormat("bti");
        // This test exercises legacy 2i on the cursor compaction path. The test-latest profile
        // defaults CREATE INDEX to SAI, which has no per-index backing table. Force the legacy
        // index so a bare CREATE INDEX builds a legacy_local_table index.
        defaultSecondaryIndexWas = DatabaseDescriptor.getDefaultSecondaryIndex();
        DatabaseDescriptor.setDefaultSecondaryIndex(CassandraIndex.NAME);
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setCursorCompactionEnabled(cursorCompactionWasEnabled);
        DatabaseDescriptor.setSelectedSSTableFormat(selectedFormatWas);
        DatabaseDescriptor.setDefaultSecondaryIndex(defaultSecondaryIndexWas);
    }

    @Test
    public void randomizedDifferential() throws Throwable
    {
        for (int round = 0; round < ROUNDS; round++)
        {
            long roundSeed = BASE_SEED + round;
            try
            {
                runRound(roundSeed);
            }
            catch (Throwable t)
            {
                throw new AssertionError("randomized 2i differential failed at round " + round
                                         + " (seed " + roundSeed + "): " + t.getMessage(), t);
            }
        }
    }

    private void runRound(long roundSeed) throws Throwable
    {
        Random rnd = new Random(roundSeed);
        Scenario scenario = randomScenario(rnd);
        List<String> script = buildScript(rnd, scenario);

        List<String> iteratorEntries = null;
        List<String> cursorEntries = null;
        List<String> iteratorSelects = null;
        List<String> cursorSelects = null;

        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable(scenario.createTable);
            createIndex(scenario.createIndex);

            // Only our forced major compaction may run.  Background auto-compaction would race with it
            // and run on whichever cursor flag happens to be set, making the differential nondeterministic.
            ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
            baseCfs.disableAutoCompaction();
            for (Index idx : baseCfs.indexManager.listIndexes())
                idx.getBackingTable().ifPresent(ColumnFamilyStore::disableAutoCompaction);

            for (String statement : script)
            {
                if (statement.equals("FLUSH"))
                    flush();
                else
                    execute(statement);
            }
            flush(); // guarantee everything is on disk in at least one sstable

            DatabaseDescriptor.setCursorCompactionEnabled(cursor);
            CompactionPipelineCounts before = CompactionPipelineCounts.mark();
            getCurrentColumnFamilyStore().forceMajorCompaction();
            CompactionPipelineCounts.assertPipelineRan(cursor, before);

            List<String> entries = indexEntries(getCurrentColumnFamilyStore());
            List<String> selects = runSelects(scenario);
            if (cursor)
            {
                cursorEntries = entries;
                cursorSelects = selects;
            }
            else
            {
                iteratorEntries = entries;
                iteratorSelects = selects;
            }
        }

        if (!iteratorEntries.equals(cursorEntries) || !iteratorSelects.equals(cursorSelects))
        {
            System.err.println("DIVERGENCE seed=" + roundSeed + " table=" + scenario.createTable
                               + " indexed=" + scenario.indexedColumn);
            System.err.println("SCRIPT: " + script);
        }
        assertEquals("index CFS content diverged", iteratorEntries, cursorEntries);
        assertEquals("index-backed SELECT results diverged", iteratorSelects, cursorSelects);
    }

    // ---- random scenario generation -----------------------------------------------------------

    private enum Shape { CLUSTERED, COMPOSITE_PK }

    private static final class Scenario
    {
        final Shape shape;
        final String indexedColumn;
        final String createTable;
        final String createIndex;

        Scenario(Shape shape, String indexedColumn, String createTable, String createIndex)
        {
            this.shape = shape;
            this.indexedColumn = indexedColumn;
            this.createTable = createTable;
            this.createIndex = createIndex;
        }
    }

    // A large gc_grace keeps every tombstone written during the test non-purgeable.  Purge with
    // gc_grace = 0 depends on the wall-clock second each compaction runs in; the iterator path and the
    // later cursor path would then purge differently and diverge for reasons unrelated to 2i.  Purge is
    // covered deterministically in Cursor2iDifferentialTest.  Here we exercise shadow-driven removal,
    // which fires on shadowing, not on purge, so it stays fully covered under a large gc_grace.
    private static final String GC_GRACE = " WITH gc_grace_seconds = 864000";

    // The fuzzer indexes only regular and static columns.  Those are the columns where the cursor path
    // actively maintains the index (maintainLegacyIndexes = true).  A clustering-column or PK-component
    // index is a no-op on the cursor path; its entries are cleaned only by base-write-time index
    // mutations and index-CFS purge, which are timing-sensitive on both the iterator and the cursor
    // path, so a byte-for-byte differential over them is unstable and does not test the cursor patch.
    // The no-op cases have deterministic coverage in Cursor2iDifferentialTest instead.
    private Scenario randomScenario(Random rnd)
    {
        if (rnd.nextInt(4) == 0)
        {
            // composite partition key: index the regular column
            String create = "CREATE TABLE %s (pk1 int, pk2 int, v int, PRIMARY KEY ((pk1, pk2)))" + GC_GRACE;
            return new Scenario(Shape.COMPOSITE_PK, "v", create, "CREATE INDEX ON %s(v)");
        }
        // clustered table: index a regular or static column
        String[] eligible = { "v", "w", "s" };
        String col = eligible[rnd.nextInt(eligible.length)];
        String create = "CREATE TABLE %s (k int, c int, s int static, v int, w int, PRIMARY KEY (k, c))" + GC_GRACE;
        return new Scenario(Shape.CLUSTERED, col, create, "CREATE INDEX ON %s(" + col + ")");
    }

    private List<String> buildScript(Random rnd, Scenario scenario)
    {
        List<String> script = new ArrayList<>();
        int ops = 8 + rnd.nextInt(13); // 8..20 mutations
        for (int i = 0; i < ops; i++)
        {
            script.add(scenario.shape == Shape.CLUSTERED ? clusteredOp(rnd) : compositeOp(rnd));
            if (rnd.nextInt(3) == 0) // roughly a third of the time, cut a new sstable
                script.add("FLUSH");
        }
        return script;
    }

    private String clusteredOp(Random rnd)
    {
        int k = pick(rnd, K_POOL);
        int c = pick(rnd, C_POOL);
        long ts = randomTimestamp(rnd);
        switch (rnd.nextInt(9))
        {
            case 0:
                return String.format("INSERT INTO %%s (k, c, s, v, w) VALUES (%d, %d, %d, %d, %d) USING TIMESTAMP %d",
                                     k, c, pick(rnd, VALUE_POOL), pick(rnd, VALUE_POOL), pick(rnd, VALUE_POOL), ts);
            case 1:
                return String.format("INSERT INTO %%s (k, c, v) VALUES (%d, %d, %d) USING TIMESTAMP %d",
                                     k, c, pick(rnd, VALUE_POOL), ts);
            case 2:
                return String.format("INSERT INTO %%s (k, s) VALUES (%d, %d) USING TIMESTAMP %d",
                                     k, pick(rnd, VALUE_POOL), ts);
            case 3:
                return String.format("DELETE v FROM %%s USING TIMESTAMP %d WHERE k = %d AND c = %d", ts, k, c);
            case 4:
                return String.format("DELETE FROM %%s USING TIMESTAMP %d WHERE k = %d AND c = %d", ts, k, c);
            case 5:
                return String.format("DELETE FROM %%s USING TIMESTAMP %d WHERE k = %d", ts, k);
            case 6:
            {
                int lo = pick(rnd, C_POOL);
                int hi = pick(rnd, C_POOL) + 1;
                return String.format("DELETE FROM %%s USING TIMESTAMP %d WHERE k = %d AND c >= %d AND c < %d",
                                     ts, k, lo, hi);
            }
            case 7:
                return String.format("DELETE s FROM %%s USING TIMESTAMP %d WHERE k = %d", ts, k);
            default:
                return String.format("UPDATE %%s USING TIMESTAMP %d SET v = %d WHERE k = %d AND c = %d",
                                     ts, pick(rnd, VALUE_POOL), k, c);
        }
    }

    private String compositeOp(Random rnd)
    {
        int pk1 = pick(rnd, PK1_POOL);
        int pk2 = pick(rnd, PK2_POOL);
        long ts = randomTimestamp(rnd);
        switch (rnd.nextInt(3))
        {
            case 0:
                return String.format("INSERT INTO %%s (pk1, pk2, v) VALUES (%d, %d, %d) USING TIMESTAMP %d",
                                     pk1, pk2, pick(rnd, VALUE_POOL), ts);
            case 1:
                return String.format("DELETE v FROM %%s USING TIMESTAMP %d WHERE pk1 = %d AND pk2 = %d", ts, pk1, pk2);
            default:
                return String.format("DELETE FROM %%s USING TIMESTAMP %d WHERE pk1 = %d AND pk2 = %d", ts, pk1, pk2);
        }
    }

    private long randomTimestamp(Random rnd)
    {
        // a small range so ties (equal ts) and inversions (older delete after newer insert) both occur
        return (rnd.nextInt(18) + 1) * 100L;
    }

    private int pick(Random rnd, int[] pool)
    {
        return pool[rnd.nextInt(pool.length)];
    }

    /** Queries the indexed column across its value pool and returns sorted, stringified rows. */
    private List<String> runSelects(Scenario scenario) throws Throwable
    {
        List<String> results = new ArrayList<>();
        for (int value : VALUE_POOL)
        {
            List<String> rows = new ArrayList<>();
            for (Object[] row : getRows(execute("SELECT * FROM %s WHERE " + scenario.indexedColumn + " = " + value)))
                rows.add(Arrays.deepToString(row));
            Collections.sort(rows);
            results.add(scenario.indexedColumn + '=' + value + "->" + rows);
        }
        return results;
    }

    // ---- index-CFS reader (same contract as Cursor2iDifferentialTest) -------------------------

    private List<String> indexEntries(ColumnFamilyStore baseCfs)
    {
        Index index = baseCfs.indexManager.listIndexes().iterator().next();
        ColumnFamilyStore indexCfs = index.getBackingTable().orElseThrow(() -> new AssertionError("no backing index table"));
        indexCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        Set<DecoratedKey> keys = new LinkedHashSet<>();
        for (SSTableReader sstable : indexCfs.getLiveSSTables())
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        keys.add(partition.partitionKey());
                    }
                }
            }
        }

        List<String> entries = new ArrayList<>();
        for (DecoratedKey key : keys)
        {
            ClusteringIndexFilter filter = new ClusteringIndexSliceFilter(Slices.with(indexCfs.metadata().comparator,
                                                                                      Slice.ALL),
                                                                          false);
            SinglePartitionReadCommand command = SinglePartitionReadCommand.create(indexCfs.metadata(),
                                                                                   FBUtilities.nowInSeconds(),
                                                                                   key,
                                                                                   ColumnFilter.all(indexCfs.metadata()),
                                                                                   filter);
            try (ReadExecutionController controller = command.executionController();
                 UnfilteredRowIterator iter = command.queryMemtableAndDisk(indexCfs, controller))
            {
                String value = ByteBufferUtil.bytesToHex(key.getKey());
                while (iter.hasNext())
                {
                    Unfiltered unfiltered = iter.next();
                    if (unfiltered.isRow())
                    {
                        Row row = (Row) unfiltered;
                        entries.add(value + '|' + row.clustering().toString(indexCfs.metadata()));
                    }
                }
            }
        }
        Collections.sort(entries);
        return entries;
    }
}
