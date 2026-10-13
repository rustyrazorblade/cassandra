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

package org.apache.cassandra.db.memtable.differential;

import java.nio.ByteBuffer;
import java.time.Duration;

import org.apache.commons.lang3.StringUtils;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

/**
 * Basic end-to-end checks of the memtable cursor flush path, via
 * {@link MemtableFlushDifferentialTester}, with small scenarios so a failure points at the basic
 * mechanism.
 * <p>
 * Every mutation uses an explicit {@code USING TIMESTAMP} from a fixed base.  The two tables are
 * populated sequentially, so an auto-assigned wall-clock timestamp would differ between them and
 * show up as a false divergence.
 */
public class BasicFlushDifferentialTest extends MemtableFlushDifferentialTester
{
    private static final long BASE_TS = 1_000_000_000_000L;

    @Test
    public void simpleInserts() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               for (int k = 0; k < 5; k++)
                                   for (int c = 0; c < 5; c++)
                                       execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++),
                                              k, c, "value-" + k + "-" + c);
                           });
    }

    @Test
    public void rowAndRangeDeletions() throws Exception
    {
        // Logical-only: a DELETE's local_delete_time is wall-clock seconds, not set by USING
        // TIMESTAMP, so it can differ between the two sequential populate() calls.
        assertFlushMatchesLogically("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               for (int c = 0; c < 20; c++)
                                   execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++),
                                          1, c, "value-" + c);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c = ?", 1, 5);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c >= ? AND c < ?", 1, 8, 12);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ?", 2);
                           }, false);
    }

    @Test
    public void ttlAndOverwrites() throws Exception
    {
        // Logical-only: a TTL row's expires_at is wall-clock based, the same risk as deletions.
        assertFlushMatchesLogically("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TTL 12345 AND TIMESTAMP " + (ts++), 1, 1, "a");
                               execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++), 1, 1, "b");
                               execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TTL 12345 AND TIMESTAMP " + (ts++), 1, 2, "c");
                           }, false);
    }

    @Test
    public void staticColumn() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, s text STATIC, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               execute("INSERT INTO " + t + " (k, s) VALUES (?, ?) USING TIMESTAMP " + (ts++), 1, "static-value");
                               for (int c = 0; c < 5; c++)
                                   execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++),
                                          1, c, "value-" + c);
                               execute("INSERT INTO " + t + " (k, s) VALUES (?, ?) USING TIMESTAMP " + (ts++), 2, "only-static");
                           });
    }

    /**
     * Covers {@code writeStaticRow}'s branches that {@code staticColumn} does not: a column-level
     * static-cell tombstone, and a whole-partition deletion that wipes a written static value.
     */
    @Test
    public void staticRowEdgeCases() throws Exception
    {
        assertFlushMatchesLogically("CREATE TABLE %s (k int, c int, s text STATIC, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               // Static value tombstoned at the column level; leaves an empty static row.
                               execute("INSERT INTO " + t + " (k, s) VALUES (?, ?) USING TIMESTAMP " + (ts++), 1, "static-value");
                               execute("DELETE s FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ?", 1);

                               // Static value set, then the whole partition deleted.
                               execute("INSERT INTO " + t + " (k, s) VALUES (?, ?) USING TIMESTAMP " + (ts++), 2, "will-be-wiped");
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ?", 2);

                               // Static value alongside regular rows, the common case.
                               execute("INSERT INTO " + t + " (k, s) VALUES (?, ?) USING TIMESTAMP " + (ts++), 3, "kept");
                               execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++), 3, 1, "row");
                           }, false);
    }

    /**
     * A memtable that holds only a partition deletion has no static columns in its sstable header,
     * even though the table has a static column.  The flush must not write a static row then.
     */
    @Test
    public void staticTablePartitionDeleteOnlyMemtable() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, s text STATIC, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ?", 1);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ?", 2);
                           });
    }

    @Test
    public void widePartition() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               for (int c = 0; c < 500; c++)
                                   execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++),
                                          1, c, "value-" + c);
                           });
    }

    @Test
    public void shardedSkipListMemtable() throws Exception
    {
        // Runs against ShardedSkipListMemtable, the other memtable class isSupported() accepts;
        // "skiplist_sharded" is a named memtable config in test/conf/cassandra.yaml.
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH memtable = 'skiplist_sharded'",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               for (int k = 0; k < 20; k++)
                                   for (int c = 0; c < 20; c++)
                                       execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++),
                                              k, c, "value-" + k + "-" + c);
                           });
    }

    /**
     * Covers individual bits of
     * {@link org.apache.cassandra.db.rows.Cell.Serializer#encodeFlags}: an empty non-null value
     * ({@code HAS_EMPTY_VALUE_MASK}), a single deleted cell with live siblings
     * ({@code IS_DELETED_MASK}), and an {@code UPDATE}-built row whose cells cannot take
     * {@code USE_ROW_TIMESTAMP_MASK}.
     */
    @Test
    public void cellFlagEdgeCases() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, w text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               // HAS_EMPTY_VALUE_MASK: an explicit empty string, not a null/absent cell.
                               execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++), 1, 1, "");

                               // IS_DELETED_MASK on one cell only: v tombstoned, w left live in the same row.
                               execute("INSERT INTO " + t + " (k, c, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP " + (ts++), 1, 2, "x", "y");
                               execute("DELETE v FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c = ?", 1, 2);

                               // UPDATE builds a row with no primary-key liveness, so its cells can never
                               // take USE_ROW_TIMESTAMP_MASK.
                               execute("UPDATE " + t + " USING TIMESTAMP " + (ts++) + " SET v = ? WHERE k = ? AND c = ?", "updated", 1, 3);
                           });
    }

    /**
     * The strict comparison must not depend on how long each table takes to write.  The scenario
     * writes TTL cells and deletions, whose expires_at and local_delete_time come from the wall
     * clock, then waits for the wall-clock second to change, so the two tables are always written
     * in different seconds.
     */
    @Test
    public void strictComparisonIgnoresWallClockBetweenTables() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, w text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               execute("INSERT INTO " + t + " (k, c, v, w) VALUES (?, ?, ?, ?) USING TTL 12345 AND TIMESTAMP " + (ts++), 1, 1, "a", "b");
                               execute("UPDATE " + t + " USING TTL 6789 AND TIMESTAMP " + (ts++) + " SET v = ? WHERE k = ? AND c = ?", "c", 1, 2);
                               execute("DELETE w FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c = ?", 1, 1);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c = ?", 1, 3);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c >= ? AND c < ?", 2, 5, 8);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ?", 3);
                               long second = Clock.Global.nowInSeconds();
                               Awaitility.await()
                                         .pollInterval(Duration.ofMillis(10))
                                         .atMost(Duration.ofSeconds(5))
                                         .until(() -> Clock.Global.nowInSeconds() > second);
                           });
    }

    /**
     * A 3-column composite clustering key with prefix range deletes at 1-column and 2-column
     * depth, the case the marker interleaving handles against a live memtable.
     */
    @Test
    public void multiColumnClusteringWithPrefixRangeDeletes() throws Exception
    {
        assertFlushMatchesLogically("CREATE TABLE %s (k int, c1 int, c2 int, c3 int, v text, PRIMARY KEY (k, c1, c2, c3))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               for (int c1 = 0; c1 < 4; c1++)
                                   for (int c2 = 0; c2 < 4; c2++)
                                       for (int c3 = 0; c3 < 4; c3++)
                                           execute("INSERT INTO " + t + " (k, c1, c2, c3, v) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP " + (ts++),
                                                  1, c1, c2, c3, "value-" + c1 + "-" + c2 + "-" + c3);
                               // 1-column prefix: every (c2, c3) under c1 = 1.
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c1 = ?", 1, 1);
                               // 2-column prefix: every c3 under (c1, c2) = (2, 1).
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c1 = ? AND c2 = ?", 1, 2, 1);
                               // fully-specified clustering: a single row.
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c1 = ? AND c2 = ? AND c3 = ?", 1, 3, 1, 1);
                           }, false);
    }

    /** {@code CLUSTERING ORDER BY ... DESC} reverses the comparator both flush paths sort by. */
    @Test
    public void clusteringOrderDesc() throws Exception
    {
        assertFlushMatchesLogically("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               for (int c = 0; c < 20; c++)
                                   execute("INSERT INTO " + t + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP " + (ts++),
                                          1, c, "value-" + c);
                               execute("DELETE FROM " + t + " USING TIMESTAMP " + (ts++) + " WHERE k = ? AND c >= ? AND c < ?", 1, 8, 12);
                           }, false);
    }

    /**
     * Variable-length clustering columns (text and blob), including an empty-string clustering
     * value.
     */
    @Test
    public void textAndBlobClustering() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c1 text, c2 blob, v text, PRIMARY KEY (k, c1, c2))",
                           (ks, tbl) -> {
                               String t = ks + "." + tbl;
                               long ts = BASE_TS;
                               execute("INSERT INTO " + t + " (k, c1, c2, v) VALUES (?, ?, ?, ?) USING TIMESTAMP " + (ts++), 1, "", ByteBufferUtil.bytes(""), "empty-clustering");
                               execute("INSERT INTO " + t + " (k, c1, c2, v) VALUES (?, ?, ?, ?) USING TIMESTAMP " + (ts++), 1, "alpha", ByteBufferUtil.bytes("beta"), "short");
                               execute("INSERT INTO " + t + " (k, c1, c2, v) VALUES (?, ?, ?, ?) USING TIMESTAMP " + (ts++), 1, "z".repeat(200), ByteBufferUtil.bytes("y".repeat(200)), "long");
                           });
    }

    // Cells for a dropped column reach the memtable after the drop: a column drop switches the
    // memtable and flushes the old one, and which metadata that flush sees depends on timing on
    // both paths.  So each scenario drops the column first and then applies rows built with the
    // metadata from before the drop, as a mutation built on an older schema would be.
    private static final long DROP_TS = BASE_TS + 1_000;
    private static final long FIXED_NOW_IN_SEC = 1_700_000_000L;

    /**
     * Applies one row through the internal write path, built with {@code metadata}.  A null
     * {@code clustering} writes the static row.
     */
    private static void applyRow(TableMetadata metadata, long timestamp, Object key, Object clustering, Object... namesAndValues)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key).timestamp(timestamp).nowInSec(FIXED_NOW_IN_SEC);
        Row.SimpleBuilder row = clustering == null ? builder.row() : builder.row(clustering);
        for (int i = 0; i < namesAndValues.length; i += 2)
            row.add((String) namesAndValues[i], namesAndValues[i + 1]);
        builder.buildAsMutation().apply();
    }

    private static TableMetadata metadataOf(String ks, String tbl)
    {
        return Schema.instance.getTableMetadata(ks, tbl);
    }

    /**
     * Cells of a dropped simple column, older than the drop, are removed through the table's
     * dropped columns.
     */
    @Test
    public void droppedSimpleColumn() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, w text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               TableMetadata beforeDrop = metadataOf(ks, tbl);
                               schemaChange("ALTER TABLE " + ks + '.' + tbl + " DROP v USING TIMESTAMP " + DROP_TS);
                               long ts = BASE_TS;
                               for (int c = 0; c < 10; c++)
                                   applyRow(beforeDrop, ts++, 1, c, "v", "v-" + c, "w", "w-" + c);
                           });
    }

    /** Cells and complex deletions of dropped non-frozen collections. */
    @Test
    public void droppedCollectionColumn() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, m map<int, text>, s set<text>, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               TableMetadata beforeDrop = metadataOf(ks, tbl);
                               schemaChange("ALTER TABLE " + ks + '.' + tbl + " DROP m USING TIMESTAMP " + DROP_TS);
                               long ts = BASE_TS;
                               // add() on a collection also writes a complex deletion just below the timestamp.
                               for (int c = 0; c < 10; c++)
                                   applyRow(beforeDrop, ts++, 1, c, "m", map(c, "a", c + 1, "b"), "s", set("x" + c, "y" + c), "v", "v-" + c);
                           });
    }

    /** A dropped static column, in a table that keeps another static column. */
    @Test
    public void droppedStaticColumn() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, s1 text static, s2 text static, v text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               TableMetadata beforeDrop = metadataOf(ks, tbl);
                               schemaChange("ALTER TABLE " + ks + '.' + tbl + " DROP s1 USING TIMESTAMP " + DROP_TS);
                               long ts = BASE_TS;
                               for (int k = 0; k < 3; k++)
                               {
                                   applyRow(beforeDrop, ts++, k, null, "s1", "s1-" + k, "s2", "s2-" + k);
                                   applyRow(beforeDrop, ts++, k, 1, "v", "v-" + k);
                               }
                           });
    }

    /** A dropped counter column, in a table that keeps another counter column. */
    @Test
    public void droppedCounterColumn() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, a counter, b counter, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               TableMetadata beforeDrop = metadataOf(ks, tbl);
                               schemaChange("ALTER TABLE " + ks + '.' + tbl + " DROP b USING TIMESTAMP " + DROP_TS);
                               long ts = BASE_TS;
                               for (int c = 0; c < 5; c++)
                                   applyRow(beforeDrop, ts++, 1, c, "a", (long) c + 1, "b", (long) c + 2);
                           });
    }

    /**
     * Columns dropped and then re-added with the same type.  Cells older than the drop are
     * removed; cells newer than the drop are kept, both those built with the old metadata and
     * those written after the re-add.
     */
    @Test
    public void droppedAndReAddedColumns() throws Exception
    {
        assertFlushMatches("CREATE TABLE %s (k int, c int, v text, m map<int, text>, w text, PRIMARY KEY (k, c))",
                           (ks, tbl) -> {
                               String t = ks + '.' + tbl;
                               TableMetadata beforeDrop = metadataOf(ks, tbl);
                               schemaChange("ALTER TABLE " + t + " DROP (v, m) USING TIMESTAMP " + DROP_TS);
                               schemaChange("ALTER TABLE " + t + " ADD (v text, m map<int, text>)");
                               long ts = BASE_TS;
                               for (int c = 0; c < 10; c++)
                                   applyRow(beforeDrop, ts++, 1, c, "v", "old-" + c, "m", map(c, "old"), "w", "w-" + c);
                               applyRow(beforeDrop, DROP_TS + 10, 1, 20, "v", "newer-than-drop", "m", map(20, "newer"));
                               long after = DROP_TS + 100;
                               for (int c = 5; c < 15; c++)
                                   execute("INSERT INTO " + t + " (k, c, v, m) VALUES (?, ?, ?, ?) USING TIMESTAMP " + (after++),
                                          1, c, "new-" + c, map(c, "new"));
                           });
    }

    /**
     * A partition key longer than 65535 bytes, which CQL rejects but an internal write does not, is
     * logged and its partition skipped ({@code SortedTableWriter.verifyPartition}), on both paths.
     */
    @Test
    public void partitionKeyLongerThan64KiBIsSkipped() throws Exception
    {
        CapturedOutput iterator = assertFlushMatches("CREATE TABLE %s (k blob, c int, v text, PRIMARY KEY (k, c))",
                                                     (ks, tbl) -> {
                                                         TableMetadata metadata = Schema.instance.getTableMetadata(ks, tbl);
                                                         long ts = BASE_TS;
                                                         for (int i = 0; i < 3; i++)
                                                             writeInternally(metadata, ByteBufferUtil.bytes("key-" + i), ts++, "small-" + i);
                                                         writeInternally(metadata, ByteBuffer.wrap(new byte[FBUtilities.MAX_UNSIGNED_SHORT + 1]), ts, "long-key");
                                                     });
        int partitions = 0;
        for (CapturedSSTable sstable : iterator.sstables)
            partitions += StringUtils.countMatches(sstable.json, "\"partition\":{");
        assertEquals("the partition with the long key must be skipped", 3, partitions);
    }

    /** Writes one row through the internal write path, which does not check the key length. */
    private static void writeInternally(TableMetadata metadata, ByteBuffer key, long timestamp, String value)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, key).timestamp(timestamp);
        builder.row(1).add("v", value);
        builder.buildAsMutation().apply();
    }
}
