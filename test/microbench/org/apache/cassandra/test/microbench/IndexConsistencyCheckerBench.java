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

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.index.internal.CassandraIndex;
import org.apache.cassandra.index.internal.IndexConsistencyChecker;
import org.apache.cassandra.tcm.ClusterMetadataService;

/**
 * Measures the legacy 2i consistency checker on a large table.
 *
 * The dataset has {@code rowCount} base rows spread over {@code sstableCount} SSTables.
 * One indexed value (the "hot" city) is shared by {@code hotCount} rows, so the index
 * holds one large partition plus a long tail of small ones.  This is the shape the
 * checker must scan on a real node.
 *
 * Two operations are measured over the same dataset:
 *
 *  - verifyWholeTable: a full verify(), which scans the base table and the index and
 *    folds both into per-token-range digests.  This is the operation to optimize.
 *  - queryHotValue: a plain 2i read that returns the {@code hotCount} rows for the hot
 *    value.  This is the read path the cursor work targets.
 *
 * repair() is not measured here.  It truncates and rebuilds the index, so it mutates
 * state and is not a repeatable steady-state operation.
 *
 * Run it with:
 *   ant microbench -Dbenchmark.name=IndexConsistencyCheckerBench
 * CPU flamegraph:
 *   ant microbench-with-profiler -Dbenchmark.name=IndexConsistencyCheckerBench
 * Allocation flamegraph:
 *   ant microbench-with-profiler -Dbenchmark.name=IndexConsistencyCheckerBench \
 *       -Dprofiler.opts="event=alloc;threads=true;output=flamegraph"
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 3, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@Threads(1)
@State(Scope.Benchmark)
public class IndexConsistencyCheckerBench extends CQLTester
{
    @Param("100000")
    protected int rowCount = 100000;

    @Param("10000")
    protected int hotCount = 10000;

    @Param("4")
    protected int sstableCount = 4;

    // A prime spread for the long-tail cities, so entries land in many token buckets.
    private static final int TAIL_CITIES = 9973;
    private static final String HOT_CITY = "hot";

    protected String keyspace;
    protected String table;
    protected ColumnFamilyStore baseCfs;
    protected ColumnFamilyStore indexCfs;
    protected IndexConsistencyChecker checker;
    protected String hotQuery;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CQLTester.setUpClass();
        createData();
    }

    protected void createData() throws Throwable
    {
        keyspace = createKeyspace("CREATE KEYSPACE %s with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } and durable_writes = false");
        table = createTable(keyspace, "CREATE TABLE %s (id int PRIMARY KEY, city text, name text)");
        execute("use " + keyspace + ";");
        String indexName = createIndex(keyspace, "CREATE INDEX ON %s (city)");
        String writeStatement = "INSERT INTO " + table + "(id, city, name) VALUES (?, ?, ?)";
        hotQuery = "SELECT id, name FROM " + table + " WHERE city = '" + HOT_CITY + "'";

        // Keep autocompaction off so the SSTable count stays fixed.
        Keyspace.system().forEach(k -> k.getColumnFamilyStores().forEach(ColumnFamilyStore::disableAutoCompaction));

        baseCfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        baseCfs.disableAutoCompaction();

        CassandraIndex index = (CassandraIndex) baseCfs.indexManager.getIndexByName(indexName);
        indexCfs = index.getIndexCfs();
        indexCfs.disableAutoCompaction();

        int perSSTable = rowCount / sstableCount;
        int id = 0;
        for (int s = 0; s < sstableCount; s++)
        {
            int upper = (s == sstableCount - 1) ? rowCount : (s + 1) * perSSTable;
            for (; id < upper; id++)
            {
                String city = id < hotCount ? HOT_CITY : ("city_" + (id % TAIL_CITIES));
                execute(writeStatement, id, city, "n" + id);
            }
            // Flush both tables so each pass adds one base SSTable and one index SSTable.
            baseCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
            indexCfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
        }

        checker = new IndexConsistencyChecker(index, IndexConsistencyChecker.DEFAULT_BUCKETS);
    }

    @TearDown(Level.Trial)
    public void teardown() throws Exception
    {
        CommitLog.instance.shutdownBlocking();
        ClusterMetadataService.instance().log().close();
        CQLTester.tearDownClass();
        CQLTester.cleanup();
    }

    @Benchmark
    public IndexConsistencyChecker.Result verifyWholeTable()
    {
        return checker.verify();
    }

    @Benchmark
    public UntypedResultSet queryHotValue() throws Throwable
    {
        return execute(hotQuery);
    }
}
