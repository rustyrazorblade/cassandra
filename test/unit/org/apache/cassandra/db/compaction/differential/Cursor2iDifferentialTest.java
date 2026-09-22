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
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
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
 * Proves that legacy secondary-index maintenance on the cursor compaction path matches the iterator
 * path.  Each scenario runs the same writes on two fresh, identically defined tables: one compacted
 * with cursor compaction off (the iterator reference), one with it on.  It then compares the live
 * index-CFS entries and the {@code SELECT ... WHERE <indexed> = ?} results.
 *
 * <p>A missing hook is invisible to {@code SELECT} alone, because the read path filters stale index
 * entries against the base data.  The proof is therefore the direct comparison of what physically
 * survives in the index CFS.  A compaction that deletes or expires an indexed cell must remove the
 * matching index entry; without the hook the cursor path leaves it behind, so the two index CFSs
 * diverge.
 *
 * <p>All tables are BTI, the format the cursor path requires.  Each scenario asserts the cursor
 * pipeline actually ran, so it cannot silently compare the iterator path against itself.
 */
public class Cursor2iDifferentialTest extends CQLTester
{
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

    /** A regular indexed column, deleted in one partition and overwritten in another. */
    @Test
    public void regularColumnIndexWithDeleteAndOverwrite() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v) VALUES (1, 10)");
            execute("INSERT INTO %s (k, v) VALUES (2, 20)");
            execute("INSERT INTO %s (k, v) VALUES (3, 30)");
            flush();

            execute("INSERT INTO %s (k, v) VALUES (1, 11)"); // overwrite: 10 stays (filtered on read), 11 added
            execute("DELETE v FROM %s WHERE k = 2");          // delete: 20 must be removed at compaction
            execute("INSERT INTO %s (k, v) VALUES (4, 40)");
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 11");
        }
        assertPathsAgree();
    }

    /** A static indexed column, deleted in one partition. */
    @Test
    public void staticColumnIndexWithDelete() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(s)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 100)");
            execute("INSERT INTO %s (k, s) VALUES (1, 7)");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 200)");
            execute("INSERT INTO %s (k, s) VALUES (2, 8)");
            flush();

            execute("DELETE s FROM %s WHERE k = 1"); // static delete: index entry 7 must be removed
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE s = 7");
            recordSelect(cursor, "SELECT k FROM %s WHERE s = 8");
        }
        assertPathsAgree();
    }

    /** A whole clustering row, indexed on a regular column, shadowed by a row deletion. */
    @Test
    public void wholeRowShadowedByRowDeletion() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10)");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 20)");
            flush();

            execute("DELETE FROM %s WHERE k = 1 AND c = 1"); // row deletion: entry for v=10 must be removed
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT c FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT c FROM %s WHERE v = 20");
        }
        assertPathsAgree();
    }

    // ---- differential bookkeeping -------------------------------------------------------------

    private final List<String> iteratorObservations = new ArrayList<>();
    private final List<String> cursorObservations = new ArrayList<>();

    private void recordIndexState(boolean cursor, List<String> entries)
    {
        (cursor ? cursorObservations : iteratorObservations).add("INDEX=" + entries);
    }

    private void recordSelect(boolean cursor, String query) throws Throwable
    {
        List<String> rows = new ArrayList<>();
        for (Object[] row : getRows(execute(query)))
            rows.add(java.util.Arrays.deepToString(row));
        Collections.sort(rows);
        (cursor ? cursorObservations : iteratorObservations).add(query + "=" + rows);
    }

    private void assertPathsAgree()
    {
        assertEquals("the cursor path produced different index/query results than the iterator path",
                     iteratorObservations, cursorObservations);
        iteratorObservations.clear();
        cursorObservations.clear();
    }

    /** Force-compacts the current table and asserts the requested pipeline ran. */
    private void compactAssertingPath(boolean cursor) throws Throwable
    {
        DatabaseDescriptor.setCursorCompactionEnabled(cursor);
        CompactionPipelineCounts before = CompactionPipelineCounts.mark();
        getCurrentColumnFamilyStore().forceMajorCompaction();
        CompactionPipelineCounts.assertPipelineRan(cursor, before);
    }

    /**
     * The live index-CFS entries of the current table's single legacy index, as sorted
     * {@code "<indexedValueHex>|<clustering>"} strings.  Reads through the index CFS so that
     * tombstoned (removed) entries do not appear.
     */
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
