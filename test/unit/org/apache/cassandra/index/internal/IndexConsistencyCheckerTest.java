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

import java.util.Collection;

import com.google.common.collect.ImmutableList;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.io.sstable.format.SSTableReader;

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

    private void insertBatch(int firstId, int lastId) throws Throwable
    {
        // Spread the rows over a few cities so the entries land in several token buckets.
        String[] cities = { "reno", "tahoe", "truckee", "sparks" };
        for (int id = firstId; id <= lastId; id++)
            execute("INSERT INTO %s (id, city, name) VALUES (?, ?, ?)", id, cities[id % cities.length], "n" + id);
    }
}
