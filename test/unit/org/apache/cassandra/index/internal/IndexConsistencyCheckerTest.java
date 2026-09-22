/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.index.internal;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.collect.ImmutableList;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end test for {@link IndexConsistencyChecker} on a legacy table-based
 * secondary index.
 *
 * The test proves the two behaviors the design needs:
 *
 *  - verify() detects the delete no-op drift.  A base delete leaves a stale index
 *    entry, because the legacy indexer treats a delete as a no-op.
 *  - repair() clears the drift and verify() is clean again.
 *
 * This test lives in the index.internal package so it can reach the protected
 * baseCfs and indexCfs fields on CassandraIndex.
 */
public class IndexConsistencyCheckerTest extends CQLTester
{
    @Test
    public void detectsAndRepairsDeleteNoOpDrift() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        execute("INSERT INTO %s (id, city, name) VALUES (1, 'reno', 'a')");
        execute("INSERT INTO %s (id, city, name) VALUES (2, 'reno', 'b')");
        execute("INSERT INTO %s (id, city, name) VALUES (3, 'tahoe', 'c')");
        execute("INSERT INTO %s (id, city, name) VALUES (4, 'reno', 'd')");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        // Put both tables on disk so the checker reads real SSTables.
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base after a normal build", checker.verify().isConsistent());

        // A base delete is a no-op in the legacy indexer, so it leaves a stale index entry.
        execute("DELETE FROM %s WHERE id = 1");
        Util.flush(baseCfs);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("verify must detect the stale entry", drift.isConsistent());
        assertEquals("exactly one token-range bucket holds the stale entry",
                     1, drift.divergentBuckets.length);

        // Repair rebuilds the index from the base, which drops the stale entry.
        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("verify must be clean after repair", checker.verify().isConsistent());
    }

    /**
     * A lost index SSTable leaves the index short of entries the base still implies.
     * The checker must detect that gap and repair() must rebuild the missing entries.
     *
     * The test writes the index across several SSTables, then drops the SSTables from
     * the first flush.  This is the same "simulate losing the file" move that
     * KeyCacheTest uses (CASSANDRA-10219): markObsolete removes them from the live set.
     */
    @Test
    public void repairsAfterIndexSSTableLoss() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        // First batch, then flush both tables.  Keep this flush's index SSTables so we
        // can drop them later.
        insertBatch(1, 100);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        // Two more batches, each flushed on its own, so the index has several SSTables.
        insertBatch(101, 200);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        insertBatch(201, 300);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        assertTrue("index has more than one SSTable", index.indexCfs.getLiveSSTables().size() > 1);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base after a normal build", checker.verify().isConsistent());

        // Drop the first flush's index SSTables to simulate losing those files.  The base
        // still holds those rows, so the index is now missing their entries.
        index.indexCfs.markObsolete(firstIndexTables, OperationType.UNKNOWN);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("verify must detect the missing entries", drift.isConsistent());
        assertTrue("at least one token-range bucket must diverge", drift.divergentBuckets.length > 0);

        // Repair clears the index and rebuilds it from the base, which restores the
        // missing entries.
        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("verify must be clean after repair", checker.verify().isConsistent());
    }

    /**
     * A table with a clustering column, so the index entry's clustering holds the base
     * partition key and the base clustering.  This exercises the multi-component canonical
     * byte path on both sides: the base side writes its clustering, and the index side
     * strips the leading base key and writes the rest.  The two must produce equal bytes,
     * or a clean index would look divergent.
     */
    @Test
    public void detectsAndRepairsWithClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, city text, name text, PRIMARY KEY (pk, ck))");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        String[] cities = { "reno", "tahoe", "truckee", "sparks" };
        for (int pk = 0; pk < 20; pk++)
            for (int ck = 0; ck < 5; ck++)
                execute("INSERT INTO %s (pk, ck, city, name) VALUES (?, ?, ?, ?)",
                        pk, ck, cities[(pk + ck) % cities.length], "n" + pk + "_" + ck);

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean index with a clustering column must match the base",
                   checker.verify().isConsistent());

        // Delete one row.  The legacy indexer treats it as a no-op, so the index keeps a
        // stale entry for that (base key, clustering) pair.
        execute("DELETE FROM %s WHERE pk = 3 AND ck = 2");
        Util.flush(baseCfs);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("verify must detect the stale clustered entry", drift.isConsistent());
        assertTrue("at least one token-range bucket must diverge", drift.divergentBuckets.length > 0);

        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("verify must be clean after repair", checker.verify().isConsistent());
    }

    /**
     * A composite (multi-column) partition key.  The base side folds the whole serialized
     * partition key; the index side reads it back from clustering component 0.  Both must
     * produce the same bytes and the same token, or a clean index would look divergent.
     * This pins the composite-PK encoding symmetry for the supported regular-column index.
     */
    @Test
    public void detectsAndRepairsWithCompositePartitionKey() throws Throwable
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 text, ck int, city text, PRIMARY KEY ((pk1, pk2), ck))");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        String[] cities = { "reno", "tahoe", "truckee", "sparks" };
        for (int pk1 = 0; pk1 < 15; pk1++)
            for (int ck = 0; ck < 4; ck++)
                execute("INSERT INTO %s (pk1, pk2, ck, city) VALUES (?, ?, ?, ?)",
                        pk1, "p" + pk1, ck, cities[(pk1 + ck) % cities.length]);

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean index on a composite-PK table must match the base",
                   checker.verify().isConsistent());

        execute("DELETE FROM %s WHERE pk1 = 3 AND pk2 = 'p3' AND ck = 1");
        Util.flush(baseCfs);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("verify must detect the stale composite-PK entry", drift.isConsistent());
        assertTrue("at least one token-range bucket must diverge", drift.divergentBuckets.length > 0);

        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("verify must be clean after repair", checker.verify().isConsistent());
    }

    /**
     * An index on a clustering-key column.  The indexed value lives in the base clustering, not in
     * a cell, so a cell-only base pass sees an empty base side and reports a false divergence.  A
     * clean index must be consistent, and dropping a batch's index SSTables must be detected.
     */
    @Test
    public void detectsAndRepairsClusteringKeyIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        String indexName = createIndex("CREATE INDEX ON %s (ck)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk = 0; pk < 40; pk++)
            for (int ck = 0; ck < 5; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + pk + "_" + ck);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 40; pk < 80; pk++)
            for (int ck = 0; ck < 5; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + pk + "_" + ck);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean clustering-key index must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on one component of a composite partition key.  The indexed value lives in the
     * partition key, not in a cell.  A clean index must be consistent, and a lost batch of index
     * SSTables must be detected and repaired.
     */
    @Test
    public void detectsAndRepairsPartitionKeyComponentIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 int, ck int, v text, PRIMARY KEY ((pk1, pk2), ck))");
        String indexName = createIndex("CREATE INDEX ON %s (pk2)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk1 = 0; pk1 < 40; pk1++)
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk1, pk2, ck, v) VALUES (?, ?, ?, ?)", pk1, pk1 % 7, ck, "v" + pk1 + "_" + ck);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk1 = 40; pk1 < 80; pk1++)
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk1, pk2, ck, v) VALUES (?, ?, ?, ?)", pk1, pk1 % 7, ck, "v" + pk1 + "_" + ck);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean partition-key-component index must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on a static column.  The static value lives in the partition static row, not in the
     * clustering rows, so a base pass that reads only clustering rows never counts it.  A clean
     * index must be consistent, and a lost batch must be detected and repaired.
     */
    @Test
    public void detectsAndRepairsStaticColumnIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v text, PRIMARY KEY (pk, ck))");
        String indexName = createIndex("CREATE INDEX ON %s (s)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk = 0; pk < 30; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk % 5);
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + pk + "_" + ck);
        }
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 30; pk < 60; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk % 5);
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + pk + "_" + ck);
        }
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean static-column index must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on a set.  Set values overlap across rows.  Each set element is one index entry.  A
     * clean index must be consistent, and a lost batch must be detected and repaired.
     */
    @Test
    public void detectsAndRepairsSetIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tags set<text>)");
        String indexName = createIndex("CREATE INDEX ON %s (tags)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        String[] tags = { "red", "green", "blue", "black" };
        for (int pk = 0; pk < 40; pk++)
            execute(String.format("INSERT INTO %%s (pk, tags) VALUES (%d, {'%s', '%s'})",
                                  pk, tags[pk % tags.length], tags[(pk + 1) % tags.length]));
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 40; pk < 80; pk++)
            execute(String.format("INSERT INTO %%s (pk, tags) VALUES (%d, {'%s', '%s'})",
                                  pk, tags[pk % tags.length], tags[(pk + 1) % tags.length]));
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean set index must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on a list that holds duplicate elements in one list.  The cell path is part of the
     * index entry, so two equal values do not XOR-cancel and hide a loss.  A clean index must be
     * consistent, and a lost batch must be detected and repaired.
     */
    @Test
    public void detectsAndRepairsListIndexWithDuplicates() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, items list<text>)");
        String indexName = createIndex("CREATE INDEX ON %s (items)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk = 0; pk < 40; pk++)
            execute("INSERT INTO %s (pk, items) VALUES (?, ['x', 'x', 'y'])", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 40; pk < 80; pk++)
            execute("INSERT INTO %s (pk, items) VALUES (?, ['x', 'x', 'y'])", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean list index with duplicates must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on map values, where two different keys map to the same value in one row.  The cell
     * path (the map key) is part of the index entry, so the two equal values do not XOR-cancel.  A
     * clean index must be consistent, and a lost batch must be detected and repaired.
     */
    @Test
    public void detectsAndRepairsMapValuesIndexWithDuplicateValue() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<text, text>)");
        String indexName = createIndex("CREATE INDEX ON %s (values(m))");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk = 0; pk < 40; pk++)
            execute("INSERT INTO %s (pk, m) VALUES (?, {'a': 'x', 'b': 'x'})", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 40; pk < 80; pk++)
            execute("INSERT INTO %s (pk, m) VALUES (?, {'a': 'x', 'b': 'x'})", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean map-values index with a duplicate value must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on map keys.  A clean index must be consistent, and a lost batch must be detected
     * and repaired.
     */
    @Test
    public void detectsAndRepairsMapKeysIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<text, text>)");
        String indexName = createIndex("CREATE INDEX ON %s (keys(m))");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk = 0; pk < 40; pk++)
            execute("INSERT INTO %s (pk, m) VALUES (?, {'a': 'x', 'b': 'y'})", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 40; pk < 80; pk++)
            execute("INSERT INTO %s (pk, m) VALUES (?, {'a': 'x', 'b': 'y'})", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean map-keys index must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * An index on map entries.  A clean index must be consistent, and a lost batch must be detected
     * and repaired.
     */
    @Test
    public void detectsAndRepairsMapEntriesIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<text, text>)");
        String indexName = createIndex("CREATE INDEX ON %s (entries(m))");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        for (int pk = 0; pk < 40; pk++)
            execute("INSERT INTO %s (pk, m) VALUES (?, {'a': 'x', 'b': 'y'})", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        Collection<SSTableReader> firstIndexTables = ImmutableList.copyOf(index.indexCfs.getLiveSSTables());

        for (int pk = 40; pk < 80; pk++)
            execute("INSERT INTO %s (pk, m) VALUES (?, {'a': 'x', 'b': 'y'})", pk);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("a clean map-entries index must match the base", checker.verify().isConsistent());

        assertRepairsAfterFirstBatchLoss(checker, index, firstIndexTables);
    }

    /**
     * repair() must not truncate the index.  It corrects only the drifted entries.  The test
     * captures the live index SSTables, introduces a stale entry through the delete no-op, and
     * repairs.  The pre-existing SSTables must all survive the repair.  A truncate-and-rebuild
     * repair would drop them, so this pins the non-destructive behavior.
     */
    @Test
    public void repairRemovesStaleEntryWithoutTruncating() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        // Keep both tables off auto-compaction so no background task removes the SSTables.
        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        insertBatch(1, 200);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        // Remember the index SSTables that exist before the repair.
        Set<SSTableReader> before = new HashSet<>(index.indexCfs.getLiveSSTables());
        assertFalse("the index must have at least one SSTable", before.isEmpty());

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base after a normal build", checker.verify().isConsistent());

        // A base delete is a no-op in the legacy indexer, so it leaves a stale index entry.
        execute("DELETE FROM %s WHERE id = 7");
        Util.flush(baseCfs);

        assertFalse("verify must detect the stale entry", checker.verify().isConsistent());

        checker.repair();

        // The repair must keep every pre-existing SSTable.  A truncate would drop them.
        assertTrue("repair must not truncate the index; the original SSTables must survive",
                   index.indexCfs.getLiveSSTables().containsAll(before));

        Util.flush(index.indexCfs);
        assertTrue("verify must be clean after repair", checker.verify().isConsistent());
    }

    /**
     * repair() must touch only the divergent buckets.  The digest localizes drift to the base
     * token-range buckets that hold it.  The test captures the index-actual digest of a clean
     * index, introduces drift in one bucket, repairs, then re-reads the index-actual digest.
     * Every non-divergent bucket must hold the same 128-bit value as before, which proves the
     * repair left the healthy ranges alone.
     */
    @Test
    public void repairTouchesOnlyDivergentBuckets() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);

        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        insertBatch(1, 200);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        IndexConsistencyChecker.Result clean = checker.verify();
        assertTrue("index must match the base after a normal build", clean.isConsistent());

        // Introduce drift in one bucket through the delete no-op.
        execute("DELETE FROM %s WHERE id = 7");
        Util.flush(baseCfs);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("verify must detect the drift", drift.isConsistent());
        Set<Integer> divergent = new HashSet<>();
        for (int bucket : drift.divergentBuckets)
            divergent.add(bucket);

        checker.repair();
        Util.flush(index.indexCfs);

        IndexConsistencyChecker.Result after = checker.verify();
        assertTrue("verify must be clean after repair", after.isConsistent());

        // Every bucket the drift did not name must hold the same index-actual value as before.
        for (int bucket = 0; bucket < IndexConsistencyChecker.DEFAULT_BUCKETS; bucket++)
        {
            if (divergent.contains(bucket))
                continue;
            assertEquals("repair must not change the high word of a healthy bucket " + bucket,
                         clean.indexActual.bucketHi(bucket), after.indexActual.bucketHi(bucket));
            assertEquals("repair must not change the low word of a healthy bucket " + bucket,
                         clean.indexActual.bucketLo(bucket), after.indexActual.bucketLo(bucket));
        }
    }

    // Drop the first batch's index SSTables, so the index is short of entries the base still holds.
    // The checker must report the gap, and repair() must rebuild the missing entries.
    private void assertRepairsAfterFirstBatchLoss(IndexConsistencyChecker checker,
                                                  CassandraIndex index,
                                                  Collection<SSTableReader> firstIndexTables) throws Throwable
    {
        assertTrue("index has more than one SSTable", index.indexCfs.getLiveSSTables().size() > 1);
        index.indexCfs.markObsolete(firstIndexTables, OperationType.UNKNOWN);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("verify must detect the missing entries", drift.isConsistent());
        assertTrue("at least one token-range bucket must diverge", drift.divergentBuckets.length > 0);

        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("verify must be clean after repair", checker.verify().isConsistent());
    }

    /**
     * A missed update leaves two errors in one place.  The base row moves from value A to value B,
     * but the index never processes the update.  The stale entry for A stays live, and the entry
     * for B never lands.  Both entries key off the same base row, so both fall in the same base
     * token-range bucket.  repair() must tombstone A and insert B in that one bucket.
     *
     * The test reproduces the missed update by dropping only the index SSTables the update wrote.
     * That leaves the old entry live and the new entry gone, which is exactly the drift a lost
     * index write produces.  The base still holds the new value.
     */
    @Test
    public void repairsMissedUpdateWithStaleAndMissingEntry() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);
        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        // Background rows spread over several buckets, so the table is not trivial.
        insertBatch(1, 200);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        // The row that will miss its index update.
        execute("INSERT INTO %s (id, city, name) VALUES (?, ?, ?)", 7000, "reno", "n7000");
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base before the update", checker.verify().isConsistent());

        // Update the indexed value, then drop only the index SSTables the update produced.
        Set<SSTableReader> beforeUpdate = new HashSet<>(index.indexCfs.getLiveSSTables());
        execute("UPDATE %s SET city = ? WHERE id = ?", "tahoe", 7000);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        index.indexCfs.markObsolete(newIndexTablesSince(index, beforeUpdate), OperationType.UNKNOWN);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("the missed update must show as drift", drift.isConsistent());
        assertEquals("both errors fall in one base-token bucket", 1, drift.divergentBuckets.length);

        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("repair must tombstone the stale value and insert the new one",
                   checker.verify().isConsistent());
    }

    /**
     * A phantom entry was never valid.  The index holds an entry for a value the base never stored,
     * pointing at a live base key.  repair() must remove only the phantom and leave that base key's
     * real entry alone.  A verify that is clean after repair proves the real entry survived; if
     * repair had removed it, the base would still imply it and verify would diverge.
     */
    @Test
    public void repairsPhantomEntryLeavingValidEntryIntact() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);
        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        insertBatch(1, 200);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base before injection", checker.verify().isConsistent());

        // id 3 has a real, correct entry.  Inject a bogus entry for a value the base never held,
        // pointing at that same base key.
        ByteBuffer baseKey = Int32Type.instance.decompose(3);
        injectLiveIndexEntry(index, UTF8Type.instance.decompose("atlantis"), baseKey,
                             Clustering.EMPTY, null, FBUtilities.timestampMicros());
        Util.flush(index.indexCfs);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("the phantom entry must show as drift", drift.isConsistent());
        assertEquals("the phantom sits in one base-token bucket", 1, drift.divergentBuckets.length);

        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("repair must remove only the phantom and keep the real entry",
                   checker.verify().isConsistent());
    }

    /**
     * Many independent drifts across many buckets, fixed in one repair pass.  The test corrupts
     * several base keys with a mix of shapes: stale entries from the delete no-op, phantom entries
     * from direct injection, and missed updates from a dropped index write.  The keys are far
     * apart, so they land in different buckets.  repair() must fix every one, and every bucket the
     * drift did not name must hold the same index-actual value as before.
     */
    @Test
    public void repairsMixedDriftAcrossManyBucketsInOnePass() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);
        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        insertBatch(1, 300);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        IndexConsistencyChecker.Result clean = checker.verify();
        assertTrue("index must match the base before corruption", clean.isConsistent());

        // Stale entries: a base delete is a no-op, so it leaves the index entry behind.
        execute("DELETE FROM %s WHERE id = ?", 10);
        execute("DELETE FROM %s WHERE id = ?", 25);
        Util.flush(baseCfs);

        // Phantom entries: inject values the base never held, on live base keys.
        injectLiveIndexEntry(index, UTF8Type.instance.decompose("ghostA"), Int32Type.instance.decompose(40),
                             Clustering.EMPTY, null, FBUtilities.timestampMicros());
        injectLiveIndexEntry(index, UTF8Type.instance.decompose("ghostB"), Int32Type.instance.decompose(55),
                             Clustering.EMPTY, null, FBUtilities.timestampMicros());
        Util.flush(index.indexCfs);

        // Missed updates: change the value, then drop only the index SSTables the update wrote.
        Set<SSTableReader> beforeUpdates = new HashSet<>(index.indexCfs.getLiveSSTables());
        execute("UPDATE %s SET city = ? WHERE id = ?", "moved70", 70);
        execute("UPDATE %s SET city = ? WHERE id = ?", "moved85", 85);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        index.indexCfs.markObsolete(newIndexTablesSince(index, beforeUpdates), OperationType.UNKNOWN);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("the mixed drift must show", drift.isConsistent());
        assertTrue("the drift must span several buckets", drift.divergentBuckets.length >= 4);

        Set<Integer> divergent = new HashSet<>();
        for (int bucket : drift.divergentBuckets)
            divergent.add(bucket);

        checker.repair();
        Util.flush(index.indexCfs);

        IndexConsistencyChecker.Result after = checker.verify();
        assertTrue("repair must fix every drift in one pass", after.isConsistent());

        // Every bucket the drift did not name must be untouched by the repair.
        for (int bucket = 0; bucket < IndexConsistencyChecker.DEFAULT_BUCKETS; bucket++)
        {
            if (divergent.contains(bucket))
                continue;
            assertEquals("repair must not change the high word of a healthy bucket " + bucket,
                         clean.indexActual.bucketHi(bucket), after.indexActual.bucketHi(bucket));
            assertEquals("repair must not change the low word of a healthy bucket " + bucket,
                         clean.indexActual.bucketLo(bucket), after.indexActual.bucketLo(bucket));
        }
    }

    /**
     * A missed update on a collection index.  The set moves from {red, green} to {red, blue}, but
     * the index misses it.  The stale entry for green stays, and the entry for blue never lands.
     * The cell path is part of each entry, so repair() must tombstone the exact stale (value, path)
     * and insert the exact new one, and leave the shared red entry alone.
     */
    @Test
    public void repairsMissedCollectionUpdate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tags set<text>)");
        String indexName = createIndex("CREATE INDEX ON %s (tags)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);
        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        for (int pk = 0; pk < 40; pk++)
            execute(String.format("INSERT INTO %%s (pk, tags) VALUES (%d, {'a%d', 'b%d'})", pk, pk, pk));
        execute("INSERT INTO %s (pk, tags) VALUES (5, {'red', 'green'})");
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base before the update", checker.verify().isConsistent());

        // Move the set to {red, blue}, then drop only the index SSTables the update wrote.
        Set<SSTableReader> beforeUpdate = new HashSet<>(index.indexCfs.getLiveSSTables());
        execute("UPDATE %s SET tags = tags - {'green'} WHERE pk = 5");
        execute("UPDATE %s SET tags = tags + {'blue'} WHERE pk = 5");
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);
        index.indexCfs.markObsolete(newIndexTablesSince(index, beforeUpdate), OperationType.UNKNOWN);

        IndexConsistencyChecker.Result drift = checker.verify();
        assertFalse("the missed collection update must show as drift", drift.isConsistent());
        assertEquals("both errors fall in one base-token bucket", 1, drift.divergentBuckets.length);

        checker.repair();
        Util.flush(index.indexCfs);

        assertTrue("repair must fix the stale and the missing element", checker.verify().isConsistent());
    }

    /**
     * repair() must be idempotent and a no-op on a clean index.  A repair of a clean index writes
     * nothing.  A second repair after a first fix writes nothing more, so the index-actual digest
     * is unchanged.  This guards against a repair that keeps re-tombstoning or re-inserting.
     */
    @Test
    public void repairIsIdempotentAndNoOpOnCleanIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        String indexName = createIndex("CREATE INDEX ON %s (city)");

        ColumnFamilyStore baseCfs = getCurrentColumnFamilyStore();
        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);
        baseCfs.disableAutoCompaction();
        index.indexCfs.disableAutoCompaction();

        insertBatch(1, 200);
        Util.flush(baseCfs);
        Util.flush(index.indexCfs);

        IndexConsistencyChecker checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
        assertTrue("index must match the base before repair", checker.verify().isConsistent());

        // A repair of a clean index must not change the live SSTables.
        Set<SSTableReader> before = new HashSet<>(index.indexCfs.getLiveSSTables());
        checker.repair();
        assertEquals("repair on a clean index must add no SSTable",
                     before, new HashSet<>(index.indexCfs.getLiveSSTables()));
        assertTrue("index must stay clean", checker.verify().isConsistent());

        // Corrupt with a stale entry, repair once, then confirm a second repair does nothing.
        execute("DELETE FROM %s WHERE id = ?", 7);
        Util.flush(baseCfs);
        assertFalse("verify must detect the stale entry", checker.verify().isConsistent());

        checker.repair();
        Util.flush(index.indexCfs);
        IndexConsistencyChecker.Result afterFirst = checker.verify();
        assertTrue("index must be clean after the first repair", afterFirst.isConsistent());

        checker.repair();
        IndexConsistencyChecker.Result afterSecond = checker.verify();
        assertTrue("index must stay clean after the second repair", afterSecond.isConsistent());
        for (int bucket = 0; bucket < IndexConsistencyChecker.DEFAULT_BUCKETS; bucket++)
        {
            assertEquals("second repair must not change the high word of bucket " + bucket,
                         afterFirst.indexActual.bucketHi(bucket), afterSecond.indexActual.bucketHi(bucket));
            assertEquals("second repair must not change the low word of bucket " + bucket,
                         afterFirst.indexActual.bucketLo(bucket), afterSecond.indexActual.bucketLo(bucket));
        }
    }

    // Write a live index entry straight into the hidden index CFS, with no matching base write.
    // This fabricates an index entry the base does not imply, such as a phantom or a stale leftover.
    // The entry is live, so repair can always tombstone it; a fabricated tombstone could instead sit
    // at a timestamp that blocks a later repair insert, which is not a state a real node reaches.
    private void injectLiveIndexEntry(CassandraIndex index, ByteBuffer indexedValue, ByteBuffer baseKey,
                                      Clustering<?> baseClustering, CellPath path, long timestampMicros)
    {
        ColumnFamilyStore indexCfs = index.getIndexCfs();
        DecoratedKey indexKey = indexCfs.decorateKey(indexedValue);
        Clustering<?> indexClustering = index.buildIndexClusteringPrefix(baseKey, baseClustering, path).build();
        Row row = BTreeRow.noCellLiveRow(indexClustering,
                                         LivenessInfo.create(timestampMicros, LivenessInfo.NO_TTL, FBUtilities.nowInSeconds()));
        PartitionUpdate upd = PartitionUpdate.singleRowUpdate(indexCfs.metadata(), indexKey, row);
        try (WriteContext ctx = index.baseCfs.keyspace.getWriteHandler().createContextForIndexing())
        {
            indexCfs.getWriteHandler().write(upd, ctx, false);
        }
    }

    // Return the index SSTables that appeared since the given checkpoint.  Dropping these with
    // markObsolete reproduces a lost index write: the effect of the writes in them disappears.
    private static Collection<SSTableReader> newIndexTablesSince(CassandraIndex index, Set<SSTableReader> checkpoint)
    {
        List<SSTableReader> fresh = new ArrayList<>();
        for (SSTableReader sstable : index.getIndexCfs().getLiveSSTables())
            if (!checkpoint.contains(sstable))
                fresh.add(sstable);
        return fresh;
    }

    private void insertBatch(int firstId, int lastId) throws Throwable
    {
        // Spread the rows over a few cities so the entries land in several token buckets.
        String[] cities = { "reno", "tahoe", "truckee", "sparks" };
        for (int id = firstId; id <= lastId; id++)
            execute("INSERT INTO %s (id, city, name) VALUES (?, ?, ?)", id, cities[id % cities.length], "n" + id);
    }
}
