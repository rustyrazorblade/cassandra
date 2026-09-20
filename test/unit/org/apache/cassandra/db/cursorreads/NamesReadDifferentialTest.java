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

import java.util.function.Supplier;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.btree.BTreeSet;

/**
 * Differential scenarios for cursor-served names reads (a {@link ClusteringIndexNamesFilter} base
 * fetch, the shape the legacy 2i read path issues in {@code CompositesSearcher.queryDataFromIndex}).
 *
 * A names read is served by {@code SinglePartitionReadCommand.queryMemtableAndSSTablesInTimestampOrder},
 * newest source first, so each intersecting sstable is read on its own.  The cursor names read
 * (CursorReads.sstableNamesIterator) materializes over the single covering slice from the first to
 * the last requested clustering, then emits the point slices, so the produced stream — the requested
 * rows plus the range-tombstone boundary markers around any covered clustering — must be
 * byte-identical to the iterator path's point-slice reader.
 *
 * This class runs under the default (BIG) format; {@link BtiNamesReadDifferentialTest} re-runs the
 * corpus under BTI, where the covering-slice seek engages.  Every scenario compares the flag-off
 * iterator run against the flag-on cursor run at the canonical-record and ReadResponse-bytes levels,
 * with the silent-fallback guard (see {@link #assertCursorNamesReadMatchesIterator}).
 */
public class NamesReadDifferentialTest extends CursorReadDifferentialTester
{
    private SSTableFormat<?, ?> originalFormat;

    /** Pins the on-disk format the scenario controls, so the corpus runs the same way under any ambient config. */
    @Before
    public void pinSelectedFormat()
    {
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(formatName());
    }

    @After
    public void restoreSelectedFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
    }

    /** The sstable format this class pins. The BTI subclass overrides it. */
    protected String formatName()
    {
        return "big";
    }

    /**
     * Builds a {@link ClusteringIndexNamesFilter} single-partition read for the given clusterings,
     * fetching all columns (statics included).  The clusterings are the requested names; the covering
     * slice the cursor path materializes over spans the first to the last of them.
     */
    protected SinglePartitionReadCommand namesCommand(ColumnFamilyStore cfs, long pk, long nowInSec, long... cks)
    {
        TableMetadata metadata = cfs.metadata();
        BTreeSet.Builder<Clustering<?>> names = BTreeSet.builder(metadata.comparator);
        for (long ck : cks)
            names.add(Util.clustering(metadata.comparator, ck));
        ClusteringIndexNamesFilter filter = new ClusteringIndexNamesFilter(names.build(), false);
        DecoratedKey key = cfs.getPartitioner().decorateKey(ByteBufferUtil.bytes(pk));
        return SinglePartitionReadCommand.create(metadata, nowInSec, ColumnFilter.all(metadata),
                                                 RowFilter.none(), DataLimits.NONE, key, filter);
    }

    /**
     * Like {@link #namesCommand}, but the clusterings decompose from arbitrary values, not longs.
     * A names read on a non-bigint clustering (such as text) needs this.
     */
    protected SinglePartitionReadCommand namesCommandValues(ColumnFamilyStore cfs, long pk, long nowInSec, Object... cks)
    {
        TableMetadata metadata = cfs.metadata();
        BTreeSet.Builder<Clustering<?>> names = BTreeSet.builder(metadata.comparator);
        for (Object ck : cks)
            names.add(Util.clustering(metadata.comparator, ck));
        ClusteringIndexNamesFilter filter = new ClusteringIndexNamesFilter(names.build(), false);
        DecoratedKey key = cfs.getPartitioner().decorateKey(ByteBufferUtil.bytes(pk));
        return SinglePartitionReadCommand.create(metadata, nowInSec, ColumnFilter.all(metadata),
                                                 RowFilter.none(), DataLimits.NONE, key, filter);
    }

    /**
     * Like {@link #namesCommandValues}, but each name is an array of clustering-component values,
     * for a table with a multi-column clustering key.
     */
    protected SinglePartitionReadCommand namesCommandComposite(ColumnFamilyStore cfs, long pk, long nowInSec, Object[]... names)
    {
        TableMetadata metadata = cfs.metadata();
        BTreeSet.Builder<Clustering<?>> clusterings = BTreeSet.builder(metadata.comparator);
        for (Object[] name : names)
            clusterings.add(Util.clustering(metadata.comparator, name));
        ClusteringIndexNamesFilter filter = new ClusteringIndexNamesFilter(clusterings.build(), false);
        DecoratedKey key = cfs.getPartitioner().decorateKey(ByteBufferUtil.bytes(pk));
        return SinglePartitionReadCommand.create(metadata, nowInSec, ColumnFilter.all(metadata),
                                                 RowFilter.none(), DataLimits.NONE, key, filter);
    }

    private void createTwoIntTable()
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
    }

    @Test
    public void multipleNamesAllPresentOneSstable() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long ck = 0; ck < 200; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        flush();

        long now = FBUtilities.nowInSeconds();
        // scattered names, in order
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 5L, 42L, 43L, 150L, 199L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void namesWithAbsentClusterings() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        // only even cks exist; the read asks for odd ones too (absent but inside the covering slice)
        for (long ck = 0; ck < 200; ck += 2)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        flush();

        long now = FBUtilities.nowInSeconds();
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 3L, 4L, 5L, 100L, 101L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void namesCoveredByRangeTombstone() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long ck = 0; ck < 200; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        // a range tombstone covering some of the requested clusterings: the point-slice reader must
        // emit boundary markers around each covered name
        execute("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", 1L, 40L, 60L);
        flush();

        long now = FBUtilities.nowInSeconds();
        // 45 and 50 sit inside the deleted range; 30 and 70 sit outside it
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 30L, 45L, 50L, 70L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void namesWithPartitionDeletion() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        execute("DELETE FROM %s WHERE pk = ?", 1L);
        // rows written after the partition delete survive it
        for (long ck = 20; ck < 40; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck + 1000, "live-" + ck);
        flush();

        long now = FBUtilities.nowInSeconds();
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 5L, 25L, 35L, 50L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void multipleSstablesTimestampOrder() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        // oldest sstable: base values
        for (long ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "old-" + ck);
        flush();
        // newer sstable: overwrites v2 for a subset
        for (long ck = 0; ck < 100; ck += 3)
            execute("UPDATE %s SET v2 = ? WHERE pk = ? AND ck = ?", "new-" + ck, 1L, ck);
        flush();
        // memtable: overwrites v1 for another subset (stays unflushed, read on the iterator path)
        for (long ck = 0; ck < 100; ck += 5)
            execute("UPDATE %s SET v1 = ? WHERE pk = ? AND ck = ?", ck + 5000, 1L, ck);

        long now = FBUtilities.nowInSeconds();
        // names touching all three sources and cells only one source updated
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 0L, 3L, 5L, 15L, 99L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void staticColumnFetchedWithNames() throws Throwable
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, s1 text static, v1 bigint, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        execute("UPDATE %s SET s1 = ? WHERE pk = ?", "static-value", 1L);
        for (long ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, v1) VALUES (?, ?, ?)", 1L, ck, ck);
        flush();

        long now = FBUtilities.nowInSeconds();
        // names present alongside the static row
        assertCursorNamesReadMatchesIterator(cfs, () -> namesCommand(cfs, 1L, now, 10L, 20L, 30L));
        // all-absent names: only the static row must come back
        assertCursorNamesReadMatchesIterator(cfs, () -> namesCommand(cfs, 1L, now, 500L, 501L));
    }

    @Test
    public void ttlAndRowDeletionAmongNames() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        // a long TTL (never expires within the test) still changes the on-disk cell encoding
        execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 1000000", 1L, 40L, 40L, "ttl-40");
        // a row-level delete for one requested clustering
        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", 1L, 50L);
        flush();

        long now = FBUtilities.nowInSeconds();
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 30L, 40L, 50L, 60L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void namesWithByteOrderClustering() throws Throwable
    {
        // A text clustering is byte-order comparable, so this is the only scenario that runs
        // ClusteringComparator's byte-order compare branch; every bigint-keyed table takes the
        // custom-comparator branch instead.  The gap rows between the requested names exercise the
        // gap skip, and a row delete and a TTL among the names vary the matched-row body.
        createTable("CREATE TABLE %s (pk bigint, ck text, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)",
                    1L, String.format("k%03d", i), (long) i, "value-" + i);
        // a row-level delete and a long TTL among the requested names
        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", 1L, "k050");
        execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 1000000", 1L, "k060", 60L, "ttl-60");
        flush();

        long now = FBUtilities.nowInSeconds();
        // scattered names with gap rows between them: k050 deleted, k060 has a TTL, k999 absent
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommandValues(cfs, 1L, now,
                                                                            "k005", "k042", "k050", "k060", "k077", "k999");
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void namesWithMultiComponentClustering() throws Throwable
    {
        // A two-column clustering exercises readRowClustering's multi-component decode and the
        // two-pointer name compare across more than one component.  The first component is text
        // (byte-order comparable), the second is bigint (a custom comparator), so a single row
        // decode runs both compare branches in ClusteringComparator.
        createTable("CREATE TABLE %s (pk bigint, ck1 text, ck2 bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck1, ck2))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        // 10 ck1 groups, 10 ck2 rows each: 100 rows, so the requested names have gap rows between them
        for (int a = 0; a < 10; a++)
            for (int b = 0; b < 10; b++)
                execute("INSERT INTO %s (pk, ck1, ck2, v1, v2) VALUES (?, ?, ?, ?, ?)",
                        1L, String.format("g%02d", a), (long) b, (long) (a * 10 + b), "value-" + a + "-" + b);
        // a row delete and a TTL among the requested names
        execute("DELETE FROM %s WHERE pk = ? AND ck1 = ? AND ck2 = ?", 1L, "g03", 3L);
        execute("INSERT INTO %s (pk, ck1, ck2, v1, v2) VALUES (?, ?, ?, ?, ?) USING TTL 1000000",
                1L, "g05", 5L, 55L, "ttl");
        flush();

        long now = FBUtilities.nowInSeconds();
        // names scattered across ck1 groups: matches, a deleted row, a TTL row, and an absent one
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommandComposite(cfs, 1L, now,
                                                                              new Object[]{ "g01", 1L },
                                                                              new Object[]{ "g03", 3L },
                                                                              new Object[]{ "g05", 5L },
                                                                              new Object[]{ "g07", 8L },
                                                                              new Object[]{ "g09", 9L },
                                                                              new Object[]{ "g09", 500L });
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }

    @Test
    public void singleName() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long ck = 0; ck < 100; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        flush();

        long now = FBUtilities.nowInSeconds();
        // a degenerate covering slice [c,c]: exercises the single-point covering-slice path
        assertCursorNamesReadMatchesIterator(cfs, () -> namesCommand(cfs, 1L, now, 42L));
    }

    /**
     * Writes one partition large enough to be row-indexed (6000 rows over the 4KiB
     * {@code column_index_size}, so many blocks), with a range tombstone spanning several blocks.
     * Under BTI this drives the per-block seeking names read ({@code CursorReads.completeNamesSeeking});
     * the range tombstone forces the per-group block seed to carry the open deletion correctly.
     */
    protected void writeLargeIndexedPartition(ColumnFamilyStore cfs) throws Throwable
    {
        for (long ck = 0; ck < 6000; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        // a range tombstone spanning many blocks; names 1500 and 2500 land inside it
        execute("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", 1L, 1000L, 3000L);
        flush();
    }

    @Test
    public void largePartitionScatteredNamesSpanningBlocks() throws Throwable
    {
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        writeLargeIndexedPartition(cfs);

        long now = FBUtilities.nowInSeconds();
        // names scattered across many row-index blocks: 5 and 500 before the tombstone, 1500 and 2500
        // inside it, 3500 and 5999 after it
        assertCursorNamesReadMatchesIterator(cfs, () -> namesCommand(cfs, 1L, now, 5L, 500L, 1500L, 2500L, 3500L, 5999L));
    }

    @Test
    public void firstGroupSeekWithOpenMarkerSeed() throws Throwable
    {
        // The first requested name lands past the first row-index block with the range tombstone
        // OPEN over it, so the first seeking group takes doSeek=true with a non-null seed from
        // blocks[0].openMarker.  This exercises the first-group open-marker seed path, which a read
        // whose first name is in block zero (largePartitionScatteredNamesSpanningBlocks) never does.
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        writeLargeIndexedPartition(cfs);

        long now = FBUtilities.nowInSeconds();
        // 1500 is inside the RT [1000,3000) and in a later block, so the first group seeks with a
        // non-null seed; 2500 also inside, 3500 after the RT closes
        assertCursorNamesReadMatchesIterator(cfs, () -> namesCommand(cfs, 1L, now, 1500L, 2500L, 3500L));
    }

    @Test
    public void firstGroupSeekWithNullSeed() throws Throwable
    {
        // Null-seed variant: the first requested name lands after the range tombstone closes, so the
        // first group still seeks into a later block but with a null open-marker seed.
        createTwoIntTable();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        writeLargeIndexedPartition(cfs);

        long now = FBUtilities.nowInSeconds();
        // 3500 is past the RT close at 3000, so the first group's seed is null
        assertCursorNamesReadMatchesIterator(cfs, () -> namesCommand(cfs, 1L, now, 3500L, 4200L, 5999L));
    }

    @Test
    public void namesWithDescendingClusteringOrder() throws Throwable
    {
        // The cursor names path SERVES a table declared WITH CLUSTERING ORDER BY (ck DESC): the gate
        // rejects only a query-level reversal, not a schema-level reversed clustering order.  On disk
        // the rows are stored descending, and the comparator routes ck through ReversedType, so the
        // two-pointer name merge and the covering-slice construction must hold under descending order.
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck)) " +
                    "WITH CLUSTERING ORDER BY (ck DESC)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long ck = 0; ck < 200; ck++)
            execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", 1L, ck, ck, "value-" + ck);
        // a range tombstone covering some requested names, and a row delete and a TTL among them
        execute("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", 1L, 40L, 60L);
        execute("DELETE FROM %s WHERE pk = ? AND ck = ?", 1L, 120L);
        execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?) USING TTL 1000000", 1L, 150L, 150L, "ttl-150");
        flush();

        long now = FBUtilities.nowInSeconds();
        // scattered names: 5 and 199 at the extremes, 45 and 50 inside the tombstone, 120 deleted,
        // 150 with a TTL, 500 absent
        Supplier<SinglePartitionReadCommand> cmd = () -> namesCommand(cfs, 1L, now, 5L, 45L, 50L, 120L, 150L, 199L, 500L);
        assertCursorNamesReadMatchesIterator(cfs, cmd);
    }
}
