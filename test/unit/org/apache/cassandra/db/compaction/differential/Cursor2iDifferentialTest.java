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
import java.util.HashSet;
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
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionPipelineCounts;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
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
import static org.junit.Assert.fail;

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

    /**
     * A range tombstone spanning several clustering rows shadows some indexed rows but not others.
     * The tombstone lands in a second sstable, so the merge must reconcile it against indexed cells
     * from the first sstable (the cross-sstable variant).
     */
    @Test
    public void rangeTombstoneSpanningRows() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10)");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 20)");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 3, 30)");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 4, 40)");
            flush();

            // range delete c in [2, 4): shadows v=20 and v=30, leaves v=10 and v=40
            execute("DELETE FROM %s WHERE k = 1 AND c >= 2 AND c < 4");
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT c FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT c FROM %s WHERE v = 20");
            recordSelect(cursor, "SELECT c FROM %s WHERE v = 30");
            recordSelect(cursor, "SELECT c FROM %s WHERE v = 40");
        }
        assertPathsAgree();
    }

    /**
     * Partition-level deletions.  A partition delete newer than its indexed cells removes them.  A
     * partition delete older than a later re-inserted cell leaves that cell (and its index entry)
     * alive.
     */
    @Test
    public void partitionDeletionNewerAndOlderWithReinsert() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 11) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 20) USING TIMESTAMP 1000");
            flush();

            // partition 1: delete newer than the inserts -> v=10 and v=11 removed
            execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 1");
            // partition 2: delete newer than v=20 (removes it) but older than the re-insert (survives)
            execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 2");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 2, 22) USING TIMESTAMP 3000");
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 11");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 22");
        }
        assertPathsAgree();
    }

    /**
     * A TTL that expires before the major compaction.  The expired indexed cell becomes a tombstone
     * and, with gc_grace_seconds = 0, is purged.  Its index entry must be gone on both paths, while
     * a non-expiring indexed cell survives.
     */
    @Test
    public void ttlExpiryRemovesIndexEntry() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v) VALUES (1, 10) USING TTL 1"); // expires before compaction
            execute("INSERT INTO %s (k, v) VALUES (2, 20)");             // no TTL: survives
            flush();

            execute("INSERT INTO %s (k, v) VALUES (3, 30)"); // second sstable so the major has overlap
            flush();

            Thread.sleep(1500); // let the TTL lapse so the cell is expired at compaction time

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 30");
        }
        assertPathsAgree();
    }

    /**
     * Two indexes on one table.  One indexed column's cell is deleted while the other survives.
     * Both index CFSs must match the iterator path, so one index's maintenance cannot hide the
     * other's.
     */
    @Test
    public void multipleIndexesOnOneTable() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(a)");
            createIndex("CREATE INDEX ON %s(b)");

            execute("INSERT INTO %s (k, a, b) VALUES (1, 10, 100)");
            execute("INSERT INTO %s (k, a, b) VALUES (2, 20, 200)");
            flush();

            execute("DELETE a FROM %s WHERE k = 1"); // a=10 removed; b=100 survives
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, allIndexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE a = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE b = 100");
            recordSelect(cursor, "SELECT k FROM %s WHERE a = 20");
        }
        assertPathsAgree();
    }

    /**
     * The indexed-cell winner comes from a different sstable than the other columns.  A later UPDATE
     * in a second sstable wins the indexed column while the first sstable still holds the rest of the
     * row.  The index must reflect the winning value, not the shadowed one.
     */
    @Test
    public void crossSstableIndexedCellWinner() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v, w) VALUES (1, 10, 1) USING TIMESTAMP 1000");
            flush();

            execute("UPDATE %s USING TIMESTAMP 2000 SET v = 99 WHERE k = 1"); // newer v winner
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 99");
        }
        assertPathsAgree();
    }

    /**
     * An index on a clustering column.  Such tables take the cursor path with
     * maintainLegacyIndexes = false, because primary-key columns are not in the captured set.  This
     * locks in the no-op posture: a row deletion and a whole-partition deletion must leave the cursor
     * and iterator index CFSs identical.
     */
    @Test
    public void clusteringColumnIndexAgrees() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(c)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10)");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 20)");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 30)");
            flush();

            execute("DELETE FROM %s WHERE k = 1 AND c = 1"); // row deletion
            execute("DELETE FROM %s WHERE k = 2");            // whole-partition deletion
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE c = 1");
            recordSelect(cursor, "SELECT k FROM %s WHERE c = 2");
        }
        assertPathsAgree();
    }

    /**
     * A KEYS index on one component of a composite partition key.  Primary-key columns are not in
     * the captured set, so maintenance is a no-op on both paths.  A row deletion and a whole-partition
     * deletion must leave the cursor and iterator index CFSs identical.
     */
    @Test
    public void partitionKeyComponentIndexAgrees() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (pk1 int, pk2 int, v int, PRIMARY KEY ((pk1, pk2))) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(pk1)");

            execute("INSERT INTO %s (pk1, pk2, v) VALUES (1, 1, 10)");
            execute("INSERT INTO %s (pk1, pk2, v) VALUES (1, 2, 20)");
            execute("INSERT INTO %s (pk1, pk2, v) VALUES (2, 1, 30)");
            flush();

            execute("DELETE FROM %s WHERE pk1 = 1 AND pk2 = 1"); // whole-partition delete
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT pk2 FROM %s WHERE pk1 = 1");
            recordSelect(cursor, "SELECT pk2 FROM %s WHERE pk1 = 2");
        }
        assertPathsAgree();
    }

    /** A regular index and a static index on the same table.  One column's cell dies while the other
     *  survives; both index CFSs must match the iterator path. */
    @Test
    public void regularAndStaticIndexTogether() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");
            createIndex("CREATE INDEX ON %s(s)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10)");
            execute("INSERT INTO %s (k, s) VALUES (1, 7)");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 20)");
            execute("INSERT INTO %s (k, s) VALUES (2, 8)");
            flush();

            execute("DELETE v FROM %s WHERE k = 1 AND c = 1"); // v=10 removed
            execute("DELETE s FROM %s WHERE k = 2");            // s=8 removed
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, allIndexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
            recordSelect(cursor, "SELECT k FROM %s WHERE s = 7");
            recordSelect(cursor, "SELECT k FROM %s WHERE s = 8");
        }
        assertPathsAgree();
    }

    /** Two indexed values for one row at equal timestamp.  The reconciliation winner is decided by
     *  value, and the surviving index entry must reflect that winner on both paths. */
    @Test
    public void sameTimestampTieResolvedByValue() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v) VALUES (1, 10) USING TIMESTAMP 1000");
            flush();
            execute("INSERT INTO %s (k, v) VALUES (1, 20) USING TIMESTAMP 1000"); // same ts, value breaks the tie
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
        }
        assertPathsAgree();
    }

    /** A row inserted without the indexed column has a null indexed value, so no index entry exists
     *  for it on either path. */
    @Test
    public void nullIndexedValueCreatesNoEntry() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, w) VALUES (1, 100)");        // v null: no entry
            execute("INSERT INTO %s (k, v, w) VALUES (2, 20, 200)");
            flush();

            execute("INSERT INTO %s (k, w) VALUES (3, 300)");        // v null: no entry
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
        }
        assertPathsAgree();
    }

    /** gc_grace_seconds is large, so the delete tombstone is not purgeable at compaction time.  The
     *  cursor path must agree with the iterator on the retained-versus-removed decision. */
    @Test
    public void gcGraceRetainsTombstoneWithinGrace() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 86400");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v) VALUES (1, 10)");
            execute("INSERT INTO %s (k, v) VALUES (2, 20)");
            flush();

            execute("DELETE v FROM %s WHERE k = 1"); // within grace: tombstone survives the compaction
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
        }
        assertPathsAgree();
    }

    /** A purgeable tombstone on a non-indexed column sits in the same row as a live indexed cell.
     *  The tombstone is purged, the indexed cell and its entry survive, and both paths agree. */
    @Test
    public void purgeableTombstoneWithLiveIndexedCell() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v, w) VALUES (1, 10, 100)");
            flush();

            execute("DELETE w FROM %s WHERE k = 1"); // tombstone on w only; v stays live
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
        }
        assertPathsAgree();
    }

    /** Three sstables each carry a version of the same indexed row.  Only the highest-timestamp value
     *  survives; the two older entries are removed.  Both paths must agree. */
    @Test
    public void threeSstablesSameIndexedRow() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 0");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, v) VALUES (1, 10) USING TIMESTAMP 1000");
            flush();
            execute("INSERT INTO %s (k, v) VALUES (1, 20) USING TIMESTAMP 2000");
            flush();
            execute("INSERT INTO %s (k, v) VALUES (1, 30) USING TIMESTAMP 3000");
            flush();

            compactAssertingPath(cursor);

            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 10");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 20");
            recordSelect(cursor, "SELECT k FROM %s WHERE v = 30");
        }
        assertPathsAgree();
    }

    /** Cassandra rejects a secondary index on a counter column, so the cursor path never has to
     *  maintain one.  Assert the rejection to lock the contract in. */
    @Test
    public void counterColumnCannotBeIndexed() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c counter)");
        try
        {
            createIndex("CREATE INDEX ON %s(c)");
            fail("expected a secondary index on a counter column to be rejected");
        }
        catch (Throwable expected)
        {
            String message = String.valueOf(expected.getMessage()) + String.valueOf(expected.getCause());
            assertEquals("counter index rejection should mention counters: " + message,
                         true, message.toLowerCase().contains("counter"));
        }
    }

    /**
     * COMPACTION and MAJOR_COMPACTION maintain legacy 2i, so a shadowed indexed entry is cleaned.
     * The cursor path must both clean it and match the iterator path.
     */
    @Test
    public void opTypeCompactionAndMajorMaintain() throws Throwable
    {
        assertOpTypeContract(OperationType.COMPACTION, true);
        assertOpTypeContract(OperationType.MAJOR_COMPACTION, true);
    }

    /**
     * TOMBSTONE_COMPACTION and ANTICOMPACTION do not maintain legacy 2i, exactly as the oracle
     * CompactionIterator.rowProcessingNeeded.  The shadowed entry is left behind, and the cursor path
     * must match the iterator path (both leave it).  ANTICOMPACTION never routes through the cursor
     * pipeline in production, so this drives it through a CompactionTask purely to exercise the gate.
     */
    @Test
    public void opTypeTombstoneAndAntiDoNotMaintain() throws Throwable
    {
        assertOpTypeContract(OperationType.TOMBSTONE_COMPACTION, false);
        assertOpTypeContract(OperationType.ANTICOMPACTION, false);
    }

    /**
     * Many distinct partitions are removed in one compaction, so the compactor reuses its single
     * base-key holder across all of them.  Each partition's removal tombstone must carry that
     * partition's own base key; if the holder leaked a stale key, a partition's tombstone would land
     * on the wrong index entry and leave the real one un-shadowed.
     *
     * <p>The differential check (cursor vs iterator) is kept, but the load-bearing guard here is a
     * self-check independent of the oracle: after every partition's indexed cell is deleted, no live
     * index entry may remain.  A single leaked base key leaves at least one entry un-shadowed, so this
     * fails even if a future change broke both paths the same way.  A large gc_grace keeps the row
     * tombstones non-purgeable, so every merge sees a dead winner and the removal fires deterministically.
     */
    @Test
    public void holderReuseAcrossManyPartitionsKeepsBaseKeys() throws Throwable
    {
        int partitions = 64;
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 864000");
            createIndex("CREATE INDEX ON %s(v)");

            // One sstable holds a distinct indexed value per partition (v = k, a bijection).
            for (int k = 0; k < partitions; k++)
                execute("INSERT INTO %s (k, v) VALUES (?, ?) USING TIMESTAMP 1000", k, k);
            flush();

            // A second sstable deletes the indexed cell in every partition, so a major merges two
            // sstables across all partitions and drives each through the reused base-key holder.
            for (int k = 0; k < partitions; k++)
                execute("DELETE v FROM %s USING TIMESTAMP 2000 WHERE k = ?", k);
            flush();

            compactAssertingPath(cursor);

            // Self-check: every removal landed on its own base key, so nothing survives.
            assertEquals("a removal tombstone landed on the wrong base key: stale index entries remain",
                         java.util.Collections.emptyList(),
                         liveIndexEntries(getCurrentColumnFamilyStore()));
            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
        }
        assertPathsAgree();
    }

    /**
     * A range tombstone shadows some indexed rows.  A large gc_grace keeps the tombstone non-purgeable,
     * so the merge sees a dead winner for each shadowed cell and the removal must fire.  The load-bearing
     * check reads only LIVE index entries, so a dropped removal shows as a surviving value.
     */
    @Test
    public void rangeTombstoneRemovalClearsLiveEntries() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 864000");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 20) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 3, 30) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 4, 40) USING TIMESTAMP 1000");
            flush();

            // range delete c in [2, 4): shadows v = 20 and v = 30, leaves v = 10 and v = 40
            execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 1 AND c >= 2 AND c < 4");
            flush();

            compactAssertingPath(cursor);

            assertEquals("the range tombstone must remove the shadowed index entries",
                         java.util.Arrays.asList("0000000a", "00000028"),
                         liveIndexedValues(getCurrentColumnFamilyStore()));
            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
        }
        assertPathsAgree();
    }

    /**
     * A partition deletion newer than its indexed cells shadows them.  A large gc_grace keeps the
     * partition tombstone non-purgeable, so each shadowed cell has a dead winner and the removal must
     * fire.  Reads only LIVE index entries.
     */
    @Test
    public void partitionDeletionRemovalClearsLiveEntries() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 864000");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 11) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 22) USING TIMESTAMP 1000");
            flush();

            execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 1"); // shadows k = 1's v = 10 and v = 11
            flush();

            compactAssertingPath(cursor);

            assertEquals("the partition deletion must remove the shadowed partition's index entries",
                         java.util.Arrays.asList("00000016"),
                         liveIndexedValues(getCurrentColumnFamilyStore()));
            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
        }
        assertPathsAgree();
    }

    /**
     * A static indexed column is deleted in one partition.  A large gc_grace keeps the static tombstone
     * non-purgeable, so the static merge sees a dead winner and the removal must fire.  This exercises
     * the separate static-row path (STATIC_CLUSTERING).  Reads only LIVE index entries.
     */
    @Test
    public void staticColumnDeletionRemovalClearsLiveEntries() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 864000");
            createIndex("CREATE INDEX ON %s(s)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 100) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, s) VALUES (1, 7) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 200) USING TIMESTAMP 1000");
            execute("INSERT INTO %s (k, s) VALUES (2, 8) USING TIMESTAMP 1000");
            flush();

            execute("DELETE s FROM %s USING TIMESTAMP 2000 WHERE k = 1"); // shadows the static s = 7
            flush();

            compactAssertingPath(cursor);

            assertEquals("the static column deletion must remove its index entry",
                         java.util.Arrays.asList("00000008"),
                         liveIndexedValues(getCurrentColumnFamilyStore()));
            recordIndexState(cursor, indexEntries(getCurrentColumnFamilyStore()));
        }
        assertPathsAgree();
    }

    /**
     * One row, two indexed columns: column a is overwritten with a new live value (no removal), column b
     * is deleted (removal).  The per-row removal gate is a row-level OR across columns, so column b's dead
     * winner must arm the transaction for the whole row.  This proves the gate does not drop b's removal,
     * and does not spuriously remove a's live winner.  The stale a = 10 overwrite orphan is retained (it is
     * filtered at read time, not removed at compaction), so column a keeps both values.
     */
    @Test
    public void mixedRowOverwriteAndDeleteGatesCorrectly() throws Throwable
    {
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int) WITH gc_grace_seconds = 864000");
            createIndex("CREATE INDEX ON %s(a)");
            createIndex("CREATE INDEX ON %s(b)");

            execute("INSERT INTO %s (k, a, b) VALUES (1, 10, 100) USING TIMESTAMP 1000");
            flush();

            execute("UPDATE %s USING TIMESTAMP 2000 SET a = 11 WHERE k = 1"); // live overwrite: no removal
            execute("DELETE b FROM %s USING TIMESTAMP 2000 WHERE k = 1");      // delete: removal fires
            flush();

            compactAssertingPath(cursor);

            assertEquals("the deleted column b must have no live index entry",
                         java.util.Collections.emptyList(),
                         liveIndexedValuesFor(getCurrentColumnFamilyStore(), "_b_idx"));
            assertEquals("the live-overwrite column a keeps the new value and the un-removed orphan",
                         java.util.Arrays.asList("0000000a", "0000000b"),
                         liveIndexedValuesFor(getCurrentColumnFamilyStore(), "_a_idx"));
            recordIndexState(cursor, allIndexEntries(getCurrentColumnFamilyStore()));
        }
        assertPathsAgree();
    }

    /**
     * Compacts a two-sstable table (one indexed cell shadowed by a delete) under {@code opType} on
     * both the iterator and cursor paths.  Asserts the two index CFSs match, and that the shadowed
     * entry was cleaned if and only if {@code expectCleaned}.
     */
    private void assertOpTypeContract(OperationType opType, boolean expectCleaned) throws Throwable
    {
        String v10Hex = "0000000a"; // the index-CFS partition key for v = 10
        List<String> perPath = new ArrayList<>();
        for (boolean cursor : new boolean[]{ false, true })
        {
            // A large gc_grace keeps the row tombstone non-purgeable, so the merge always sees a dead row
            // and the removal fires deterministically.  With gc_grace = 0 the row could purge before the
            // merge, and whether onRowMerge fires would depend on the wall-clock second.
            createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 864000");
            createIndex("CREATE INDEX ON %s(v)");

            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 10)");
            execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 20)");
            flush();

            execute("DELETE FROM %s WHERE k = 1 AND c = 1"); // whole row for v = 10 removed
            flush();

            compactWithOpType(cursor, opType);
            perPath.add(liveIndexEntries(getCurrentColumnFamilyStore()).toString());
        }
        assertEquals("cursor and iterator index state must agree for " + opType, perPath.get(0), perPath.get(1));

        boolean cleaned = !perPath.get(0).contains(v10Hex);
        if (expectCleaned)
            assertEquals(opType + " must clean the shadowed index entry", true, cleaned);
        else
            assertEquals(opType + " must leave the shadowed index entry", false, cleaned);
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
     * Compacts all live sstables of the current table under a chosen {@link OperationType}, then
     * asserts the requested pipeline ran.  The op type flows straight to the compactor, so it
     * exercises the {@code maintainLegacyIndexes} gate for that exact type.
     */
    private void compactWithOpType(boolean cursor, OperationType opType) throws Throwable
    {
        DatabaseDescriptor.setCursorCompactionEnabled(cursor);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> originals = new HashSet<>(cfs.getLiveSSTables());
        CompactionPipelineCounts before = CompactionPipelineCounts.mark();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(originals, opType))
        {
            CompactionTask task = new CompactionTask(cfs, txn, FBUtilities.nowInSeconds());
            task.setCompactionType(opType);
            task.execute(CompactionManager.instance.active);
        }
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
        return indexEntries(index);
    }

    /**
     * The live entries of every legacy index on the base table, each prefixed with its index name.
     * Used by the multi-index scenario so one index's maintenance cannot mask another's.
     */
    private List<String> allIndexEntries(ColumnFamilyStore baseCfs)
    {
        List<String> all = new ArrayList<>();
        String tablePrefix = baseCfs.name; // strip the volatile per-iteration table name from the index name
        for (Index index : baseCfs.indexManager.listIndexes())
        {
            String name = index.getIndexMetadata().name;
            String label = name.startsWith(tablePrefix) ? name.substring(tablePrefix.length()) : name;
            for (String entry : indexEntries(index))
                all.add(label + ':' + entry);
        }
        Collections.sort(all);
        return all;
    }

    /**
     * The single legacy index's entries that are still LOGICALLY LIVE, i.e. not shadowed by a removal
     * tombstone.  The plain {@link #indexEntries(ColumnFamilyStore)} reader reports every physical row,
     * including entries a maintaining compaction has tombstoned; this reader excludes those, so it shows
     * exactly the entries a maintaining op type removed.
     */
    private List<String> liveIndexEntries(ColumnFamilyStore baseCfs)
    {
        return indexEntries(baseCfs.indexManager.listIndexes().iterator().next(), true);
    }

    /**
     * The current table's single index reduced to the sorted indexed-value hex tokens of its live
     * entries.  It drops the clustering half of each entry, so an assertion states only which indexed
     * values still have a live posting.  This is the reader that observes a removal firing: a removed
     * entry is tombstoned and does not appear.
     */
    private List<String> liveIndexedValues(ColumnFamilyStore baseCfs)
    {
        List<String> values = new ArrayList<>();
        for (String entry : liveIndexEntries(baseCfs))
            values.add(entry.substring(0, entry.indexOf('|')));
        Collections.sort(values);
        return values;
    }

    /**
     * Like {@link #liveIndexedValues}, but for the base table's index whose name ends with the given
     * suffix.  Used by the mixed-column scenario, where one table carries two indexes and each must be
     * checked on its own.
     */
    private List<String> liveIndexedValuesFor(ColumnFamilyStore baseCfs, String indexNameSuffix)
    {
        Index index = null;
        for (Index candidate : baseCfs.indexManager.listIndexes())
            if (candidate.getIndexMetadata().name.endsWith(indexNameSuffix))
                index = candidate;
        if (index == null)
            throw new AssertionError("no index with name ending " + indexNameSuffix);
        List<String> values = new ArrayList<>();
        for (String entry : indexEntries(index, true))
            values.add(entry.substring(0, entry.indexOf('|')));
        Collections.sort(values);
        return values;
    }

    private List<String> indexEntries(Index index)
    {
        return indexEntries(index, false);
    }

    private List<String> indexEntries(Index index, boolean liveOnly)
    {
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
                        if (liveOnly && !row.hasLiveData(FBUtilities.nowInSeconds(), false))
                            continue;
                        entries.add(value + '|' + row.clustering().toString(indexCfs.metadata()));
                    }
                }
            }
        }
        Collections.sort(entries);
        return entries;
    }
}
