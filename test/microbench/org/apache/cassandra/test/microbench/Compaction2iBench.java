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

import java.io.IOException;
import java.util.Collections;
import java.util.Set;

import org.openjdk.jmh.annotations.Param;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.index.Index;

/**
 * Allocation and CPU A/B for legacy-2i maintenance on the cursor compaction path versus the iterator
 * path.  It reuses {@link CompactionBench}'s snapshot/restore-per-invocation fixture, but the table
 * carries a legacy index on a bounded-cardinality regular column, so every measured major compaction
 * also maintains the index.
 *
 * <p>Run the A/B with the {@code isCursor} parameter and JMH's GC profiler for normalized bytes/op:
 *
 * <pre>
 *   ant microbench -Dbenchmark.name=Compaction2iBench \
 *       -Djmh.args="-p isCursor=true,false -prof gc"
 * </pre>
 *
 * and with async-profiler for flamegraphs:
 *
 * <pre>
 *   ant microbench-with-profiler -Dbenchmark.name=Compaction2iBench \
 *       -Dprofiler.opts="event=alloc;output=flamegraph" -Djmh.args="-p isCursor=true,false"
 *   ant microbench-with-profiler -Dbenchmark.name=Compaction2iBench \
 *       -Dprofiler.opts="event=cpu;output=flamegraph" -Djmh.args="-p isCursor=true,false"
 * </pre>
 *
 * <p>The measured compaction runs against an index rebuilt from the restored base (see
 * {@link #resetSnapshot}), so it is free of overwrite orphans.  This does not soften the A/B: the
 * cursor path's added allocation is the per-row capture-and-diff pass, which fires for every merged
 * row regardless of orphans; only the count of removal tombstones written differs, and that is a
 * lower-order term shared by both paths.
 */
public class Compaction2iBench extends CompactionBench
{
    /** Distinct indexed values; small so posting lists are large and merges do real index work. */
    @Param("1000")
    protected int distinctValues = 1000;

    private String indexName;

    @Override
    protected void createSStables()
    {
        keyspace = createKeyspace("CREATE KEYSPACE %s with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } and durable_writes = false");
        table = createTable(keyspace, "CREATE TABLE %s (userid bigint, picid bigint, val bigint, PRIMARY KEY(userid, picid)) " +
                                      "WITH compaction = {'class':'UnifiedCompactionStrategy'} " +
                                      "AND memtable = 'trie' " +
                                      "AND gc_grace_seconds = 864000");
        createIndex(keyspace, "CREATE INDEX ON %s(val)");
        execute("use " + keyspace + ';');
        writeStatement = "INSERT INTO " + table + "(userid,picid,val)VALUES(?,?,?)";

        Keyspace.system().forEach(k -> k.getColumnFamilyStores().forEach(ColumnFamilyStore::disableAutoCompaction));

        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        for (Index idx : cfs.indexManager.listIndexes())
        {
            indexName = idx.getIndexMetadata().name;
            idx.getBackingTable().ifPresent(ColumnFamilyStore::disableAutoCompaction);
        }

        for (int j = 0; j < sstableCount; j++)
        {
            int pPrefix = overlap.startsWith("PK") ? 0 : j * rowCount;
            for (long i = 0; i < rowCount; i++)
            {
                long userid = pPrefix + i;
                long val = (i + (long) j) % distinctValues;
                execute(writeStatement, userid, i, val);
                // a fraction of deletes and value overwrites, so compaction has real index maintenance to do
                if (i % 17 == 0)
                    execute("DELETE val FROM " + table + " WHERE userid = ? AND picid = ?", userid, i);
                else if (i % 23 == 0)
                    execute("UPDATE " + table + " SET val = ? WHERE userid = ? AND picid = ?", (val + 1) % distinctValues, userid, i);
            }
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
        }
    }

    @Override
    public void resetSnapshot() throws IOException, InterruptedException
    {
        super.resetSnapshot(); // truncates, restores the base sstables, loadNewSSTables
        // the base restore does not carry the index; rebuild it so the next measured compaction has an
        // index to maintain. Not measured: this runs in @TearDown(Level.Invocation).
        if (indexName != null)
        {
            Set<String> names = Collections.singleton(indexName);
            cfs.indexManager.rebuildIndexesBlocking(names);
        }
    }
}
