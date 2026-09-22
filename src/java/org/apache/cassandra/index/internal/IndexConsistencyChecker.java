/*
 *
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
 *
 */
package org.apache.cassandra.index.internal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.internal.keys.KeysIndex;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.memory.HeapCloner;

/**
 * Computes and compares per-token-range digests for a legacy secondary index,
 * to find where the index has drifted from its base table on this node.
 *
 * Two digests are built over the same canonical tuple.  The tuple is the stored
 * index entry: the indexed-value bytes and the index-table clustering components.
 * The base pass derives this tuple from base rows.  The index pass reads it back
 * from the index table.  Both sides use the engine's own write-path mapping
 * ({@link CassandraIndex#getIndexedValue} and
 * {@link CassandraIndex#buildIndexClusteringPrefix}), so the two sides produce
 * identical bytes for the same entry.
 *
 * A bucket differs exactly when the index does not match the base for that token
 * range.  This finds both a missing entry and a stale entry (the delete no-op).
 *
 * This checker supports every legacy table-based index kind: a regular column, a
 * clustering-key column, a partition-key component, a static column, and a
 * collection (set, list, map on keys, values, or entries).  It does not support a
 * legacy KEYS index; the constructor rejects one.
 *
 * This prototype reads the current merged view of each table with a local range
 * read.  The merge applies tombstones across SSTables and the memtable, so a
 * deleted base row does not count as live.  A per-SSTable scan cannot do this: the
 * data and its later tombstone sit in different SSTables.
 *
 * The incremental, metadata-carried digest (kept current on the write and
 * compaction paths) is the next optimization step; this class proves the detection
 * and the repair are correct.
 */
public class IndexConsistencyChecker
{
    public static final int DEFAULT_BUCKETS = 256;

    private final CassandraIndex index;
    private final ColumnFamilyStore baseCfs;
    private final ColumnFamilyStore indexCfs;
    private final ColumnMetadata indexedColumn;
    private final IPartitioner basePartitioner;
    private final Splitter splitter;
    private final Range<Token> fullRange;
    private final int numBuckets;
    // Upper-bound token of each bucket, ascending, computed once.  A row's bucket is the
    // first bound not less than its token, found by binary search.  This replaces a
    // per-row Splitter.positionInRange call, which does BigInteger math on every row.
    // Null when the splitter cannot divide the ring into numBuckets parts; then we fall
    // back to positionInRange.
    private final Token[] bucketUpperBounds;
    // One scratch buffer, reused for every row's canonical bytes.  The digest hashes each row's
    // bytes at once and keeps no reference, so a single buffer is safe.  verify() runs the two
    // digest passes one after the other on the same thread, so they share it without conflict.
    private final DataOutputBuffer scratch = new DataOutputBuffer(128);

    public IndexConsistencyChecker(CassandraIndex index, int numBuckets)
    {
        // A legacy KEYS index has no specialized entry format, so decodeEntry throws.  The index
        // pass cannot read its entries back.  Reject it here with a clear message.
        if (index instanceof KeysIndex)
            throw new IllegalArgumentException("IndexConsistencyChecker does not support legacy KEYS indexes");

        this.index = index;
        this.baseCfs = index.baseCfs;
        this.indexCfs = index.indexCfs;
        this.indexedColumn = index.getIndexedColumn();
        this.basePartitioner = baseCfs.getPartitioner();
        this.splitter = basePartitioner.splitter()
                                       .orElseThrow(() -> new IllegalStateException("partitioner has no splitter; cannot bucket by token"));
        Token min = basePartitioner.getMinimumToken();
        this.fullRange = new Range<>(min, min);
        this.numBuckets = numBuckets;
        this.bucketUpperBounds = precomputeBucketBounds();
    }

    private Token[] precomputeBucketBounds()
    {
        List<Splitter.WeightedRange> ranges =
            Collections.singletonList(new Splitter.WeightedRange(1.0, fullRange));
        List<Token> bounds = splitter.splitOwnedRanges(numBuckets, ranges, false);
        // A ring too small to split into numBuckets parts returns a single token.  Fall
        // back to positionInRange in that case.
        if (bounds.size() != numBuckets)
            return null;
        return bounds.toArray(new Token[0]);
    }

    /** Result of a verify: the two digests and the buckets that differ. */
    public static class Result
    {
        public final IndexConsistencyDigest baseExpected;
        public final IndexConsistencyDigest indexActual;
        public final int[] divergentBuckets;

        Result(IndexConsistencyDigest baseExpected, IndexConsistencyDigest indexActual, int[] divergentBuckets)
        {
            this.baseExpected = baseExpected;
            this.indexActual = indexActual;
            this.divergentBuckets = divergentBuckets;
        }

        public boolean isConsistent()
        {
            return divergentBuckets.length == 0;
        }
    }

    /** Build both digests from live SSTables and compare them. */
    public Result verify()
    {
        // Sample the time once, so both passes and the base read use the same now.  Two separate
        // samples can straddle a TTL expiry and report a false divergence.
        long nowInSec = FBUtilities.nowInSeconds();
        IndexConsistencyDigest baseExpected = computeBaseExpected(nowInSec);
        IndexConsistencyDigest indexActual = computeIndexActual(nowInSec);
        return new Result(baseExpected, indexActual, baseExpected.divergentBuckets(indexActual));
    }

    /** Verify, then repair only the token ranges that drifted. */
    public void repair()
    {
        repair(verify());
    }

    /**
     * Repair the index so it matches the base again, touching only the drifted token ranges.
     *
     * The old repair truncated the whole index and rebuilt it.  That is wrong: it is a
     * destructive full-table blackout, and it throws away good entries to fix a few bad ones.
     *
     * This repair is surgical.  It uses the divergent buckets the verify already found.  For
     * those token ranges only it builds the expected entry set (from the base rows) and the
     * actual entry set (from the index).  It then applies the difference: it inserts an entry the
     * index is missing, and it tombstones a stale entry the base no longer implies.  A healthy
     * entry, even one in a divergent bucket, is left untouched.  Nothing is truncated.
     */
    public void repair(Result result)
    {
        if (result.isConsistent())
            return;

        Set<Integer> divergent = new HashSet<>();
        for (int bucket : result.divergentBuckets)
            divergent.add(bucket);

        long nowInSec = FBUtilities.nowInSeconds();
        // Both sets are keyed by the canonical entry bytes, so an entry present on both sides
        // matches and needs no work.  The materials are cloned to the heap, so they stay valid
        // after the read iterators close.
        Map<ByteBuffer, ExpectedEntry> expected = collectExpected(divergent, nowInSec);
        Map<ByteBuffer, ActualEntry> actual = collectActual(divergent, nowInSec);

        try (WriteContext ctx = baseCfs.keyspace.getWriteHandler().createContextForIndexing())
        {
            // Insert an entry the base implies but the index does not hold.
            for (Map.Entry<ByteBuffer, ExpectedEntry> e : expected.entrySet())
            {
                if (actual.containsKey(e.getKey()))
                    continue;
                ExpectedEntry entry = e.getValue();
                DecoratedKey indexKey = indexCfs.decorateKey(entry.indexedValue);
                writeIndexRow(ctx, indexKey, BTreeRow.noCellLiveRow(entry.indexClustering, entry.info));
            }
            // Tombstone a stale entry the index holds but the base no longer implies.  The
            // tombstone timestamp must beat the stale entry's own timestamp, so it shadows it.
            for (Map.Entry<ByteBuffer, ActualEntry> a : actual.entrySet())
            {
                if (expected.containsKey(a.getKey()))
                    continue;
                ActualEntry entry = a.getValue();
                long timestamp = Math.max(FBUtilities.timestampMicros(), entry.timestamp + 1);
                DecoratedKey indexKey = indexCfs.decorateKey(entry.indexedValue);
                Row row = BTreeRow.emptyDeletedRow(entry.indexClustering,
                                                   Row.Deletion.regular(DeletionTime.build(timestamp, nowInSec)));
                writeIndexRow(ctx, indexKey, row);
            }
        }
    }

    private void writeIndexRow(WriteContext ctx, DecoratedKey indexKey, Row row)
    {
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(indexCfs.metadata(), indexKey, row);
        indexCfs.getWriteHandler().write(update, ctx, false);
    }

    // Build the entries the base rows currently imply.  This reproduces the write-path enumeration
    // in CassandraIndex.Indexer.insertRow, so it is correct for every index kind.
    private IndexConsistencyDigest computeBaseExpected(long nowInSec)
    {
        IndexConsistencyDigest digest = new IndexConsistencyDigest(numBuckets);
        // One reused sink folds each entry into the current partition's bucket.  A field holds the
        // bucket, so the base pass allocates no per-partition lambda and stays on the fast path.
        FoldingSink sink = new FoldingSink(digest);
        PartitionRangeReadCommand command = fullRangeRead(baseCfs, nowInSec);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    DecoratedKey baseKey = partition.partitionKey();
                    sink.bucket = bucketFor(baseKey.getToken());
                    enumerateExpected(baseKey, partition.staticRow(), nowInSec, sink);
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (unfiltered instanceof Row)
                            enumerateExpected(baseKey, (Row) unfiltered, nowInSec, sink);
                    }
                }
            }
        }
        return digest;
    }

    // Collect the expected entries in the divergent token ranges, keyed by canonical bytes.
    private Map<ByteBuffer, ExpectedEntry> collectExpected(Set<Integer> divergent, long nowInSec)
    {
        Map<ByteBuffer, ExpectedEntry> out = new HashMap<>();
        // The sink clones each entry to the heap and stores it under its canonical key.
        ExpectedSink sink = (indexedValue, indexClustering, info) ->
        {
            try
            {
                ByteBuffer key = canonicalKey(indexedValue, indexClustering);
                out.put(key, new ExpectedEntry(ByteBufferUtil.clone(indexedValue),
                                               indexClustering.clone(HeapCloner.instance),
                                               info));
            }
            catch (IOException e)
            {
                throw new RuntimeException("failed to build canonical index-entry bytes", e);
            }
        };
        PartitionRangeReadCommand command = fullRangeRead(baseCfs, nowInSec);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    DecoratedKey baseKey = partition.partitionKey();
                    // A base partition maps to one bucket.  Skip a partition outside the drift.
                    if (!divergent.contains(bucketFor(baseKey.getToken())))
                        continue;
                    enumerateExpected(baseKey, partition.staticRow(), nowInSec, sink);
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (unfiltered instanceof Row)
                            enumerateExpected(baseKey, (Row) unfiltered, nowInSec, sink);
                    }
                }
            }
        }
        return out;
    }

    // Emit the index entries a single base row implies.  This mirrors
    // CassandraIndex.Indexer.insertRow: it uses the same skip rule and the same per-kind mapping.
    private void enumerateExpected(DecoratedKey key, Row row, long nowInSec, ExpectedSink sink)
    {
        // A static row only matters to a static-column or partition-key index.  Skip it otherwise,
        // exactly like insertRow.
        if (row.isStatic() && !indexedColumn.isStatic() && !indexedColumn.isPartitionKey())
            return;

        if (indexedColumn.isPrimaryKeyColumn())
        {
            // A primary-key index (clustering or partition key) has an entry when the row is live.
            // Compute the primary-key liveness the same way the write path does.
            LivenessInfo liveness = getPrimaryKeyIndexLiveness(row, nowInSec);
            if (liveness.timestamp() != LivenessInfo.NO_TIMESTAMP)
                emitExpected(key.getKey(), row.clustering(), null, liveness, sink);
        }
        else if (indexedColumn.isComplex())
        {
            // A collection index has one entry per live cell.  The cell path is part of the entry,
            // so duplicate values do not collapse.
            ComplexColumnData data = row.getComplexColumnData(indexedColumn);
            if (data == null)
                return;
            for (Cell<?> cell : data)
                if (cell.isLive(nowInSec))
                    emitExpected(key.getKey(), row.clustering(), cell,
                                 LivenessInfo.withExpirationTime(cell.timestamp(), cell.ttl(), cell.localDeletionTime()),
                                 sink);
        }
        else
        {
            // A simple regular or static column has one entry when its cell is live.
            Cell<?> cell = row.getCell(indexedColumn);
            if (cell == null || !cell.isLive(nowInSec))
                return;
            emitExpected(key.getKey(), row.clustering(), cell,
                         LivenessInfo.withExpirationTime(cell.timestamp(), cell.ttl(), cell.localDeletionTime()),
                         sink);
        }
    }

    // Derive the stored index entry for a base row, then hand it to the sink.  The indexed value
    // and the index clustering come from the engine's own write-path mapping, so the base side
    // matches the index side byte for byte.  cell is null for a primary-key index.
    private void emitExpected(ByteBuffer baseKey, Clustering<?> baseClustering, Cell<?> cell,
                              LivenessInfo info, ExpectedSink sink)
    {
        ByteBuffer indexedValue = index.getIndexedValue(baseKey,
                                                        baseClustering,
                                                        cell == null ? null : cell.path(),
                                                        cell == null ? null : cell.buffer());
        Clustering<?> indexClustering = index.buildIndexClusteringPrefix(baseKey,
                                                                         baseClustering,
                                                                         cell == null ? null : cell.path()).build();
        sink.accept(indexedValue, indexClustering, info);
    }

    // Reproduce CassandraIndex.getPrimaryKeyIndexLiveness (private on the write path).  The entry's
    // timestamp is the row's primary-key liveness, raised to any later live cell timestamp.
    private LivenessInfo getPrimaryKeyIndexLiveness(Row row, long nowInSec)
    {
        long timestamp = row.primaryKeyLivenessInfo().timestamp();
        int ttl = row.primaryKeyLivenessInfo().ttl();
        for (Cell<?> cell : row.cells())
        {
            if (cell.isLive(nowInSec) && cell.timestamp() > timestamp)
                timestamp = cell.timestamp();
        }
        return LivenessInfo.create(timestamp, ttl, nowInSec);
    }

    // Build the entries the index physically holds.
    private IndexConsistencyDigest computeIndexActual(long nowInSec)
    {
        IndexConsistencyDigest digest = new IndexConsistencyDigest(numBuckets);
        List<ISSTableScanner> scanners = openIndexScanners();
        if (scanners.isEmpty())
            return digest;
        try (UnfilteredPartitionIterator partitions = UnfilteredPartitionIterators.merge(scanners, null))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    // The index partition key is the indexed value.
                    DecoratedKey indexKey = partition.partitionKey();
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (!(unfiltered instanceof Row))
                            continue;
                        Row row = (Row) unfiltered;
                        if (!isPresentEntry(row, nowInSec))
                            continue;
                        int bucket = bucketFor(baseTokenOf(indexKey, row));
                        foldCanonical(bucket, indexKey.getKey(), row.clustering(), digest);
                    }
                }
            }
        }
        return digest;
    }

    // Collect the actual index entries in the divergent token ranges, keyed by canonical bytes.
    private Map<ByteBuffer, ActualEntry> collectActual(Set<Integer> divergent, long nowInSec)
    {
        Map<ByteBuffer, ActualEntry> out = new HashMap<>();
        List<ISSTableScanner> scanners = openIndexScanners();
        if (scanners.isEmpty())
            return out;
        try (UnfilteredPartitionIterator partitions = UnfilteredPartitionIterators.merge(scanners, null))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    DecoratedKey indexKey = partition.partitionKey();
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (!(unfiltered instanceof Row))
                            continue;
                        Row row = (Row) unfiltered;
                        if (!isPresentEntry(row, nowInSec))
                            continue;
                        if (!divergent.contains(bucketFor(baseTokenOf(indexKey, row))))
                            continue;
                        try
                        {
                            ByteBuffer key = canonicalKey(indexKey.getKey(), row.clustering());
                            out.put(key, new ActualEntry(ByteBufferUtil.clone(indexKey.getKey()),
                                                         row.clustering().clone(HeapCloner.instance),
                                                         row.primaryKeyLivenessInfo().timestamp()));
                        }
                        catch (IOException e)
                        {
                            throw new RuntimeException("failed to build canonical index-entry bytes", e);
                        }
                    }
                }
            }
        }
        return out;
    }

    // An index table is hidden: it is not addressable through the normal read path, so a range
    // read resolves to the base table.  Read the index CFS directly instead.  Merge its SSTable
    // scanners, which reconciles cells across SSTables and drops a cell that a later tombstone
    // shadows.  The caller flushes the index first, so the memtable is empty.
    private List<ISSTableScanner> openIndexScanners()
    {
        List<ISSTableScanner> scanners = new ArrayList<>();
        for (SSTableReader sstable : indexCfs.getLiveSSTables())
            scanners.add(sstable.getScanner());
        return scanners;
    }

    // A present entry is a live primary-key row; a deleted entry is an empty deleted row.
    private static boolean isPresentEntry(Row row, long nowInSec)
    {
        return row.primaryKeyLivenessInfo().isLive(nowInSec);
    }

    // decodeEntry recovers the base partition key, so we bucket by the base token.  The base side
    // buckets by the same token, so the two agree.
    private Token baseTokenOf(DecoratedKey indexKey, Row row)
    {
        IndexEntry entry = index.decodeEntry(indexKey, row);
        return basePartitioner.getToken(entry.indexedKey);
    }

    // Build a full-table local read for a CFS.  The read merges all SSTables and the
    // memtable, so tombstones apply and only the current live view remains.  The range
    // uses the CFS partitioner: an index CFS runs on a LocalPartitioner, which does not
    // match the partitioner its schema metadata reports.
    private static PartitionRangeReadCommand fullRangeRead(ColumnFamilyStore cfs, long nowInSec)
    {
        return PartitionRangeReadCommand.create(cfs.metadata(),
                                                nowInSec,
                                                ColumnFilter.all(cfs.metadata()),
                                                RowFilter.none(),
                                                DataLimits.NONE,
                                                DataRange.allData(cfs.getPartitioner()),
                                                ReadCommand.PotentialTxnConflicts.DISALLOW);
    }

    private int bucketFor(Token token)
    {
        if (bucketUpperBounds != null)
        {
            // Find the first bound not less than the token.  binarySearch returns the match
            // index, or -(insertion point) - 1 when there is no exact match.  Either way the
            // bucket is the insertion point, clamped to the last bucket.
            int pos = Arrays.binarySearch(bucketUpperBounds, token);
            int bucket = pos >= 0 ? pos : -pos - 1;
            return bucket >= numBuckets ? numBuckets - 1 : bucket;
        }
        double pos = splitter.positionInRange(token, fullRange);
        if (pos < 0)
            return 0;
        int bucket = (int) (pos * numBuckets);
        return bucket >= numBuckets ? numBuckets - 1 : bucket;
    }

    // Fold one index entry into the digest.  Uses the reused scratch buffer with no copy.
    private void foldCanonical(int bucket, ByteBuffer indexedValue, Clustering<?> clustering,
                               IndexConsistencyDigest digest)
    {
        try
        {
            writeCanonical(indexedValue, clustering);
            digest.fold(bucket, scratch.unsafeGetBufferAndFlip());
        }
        catch (IOException e)
        {
            throw new RuntimeException("failed to build canonical index-entry bytes", e);
        }
    }

    // Build the canonical bytes and return a fresh copy, safe to use as a map key.
    private ByteBuffer canonicalKey(ByteBuffer indexedValue, Clustering<?> clustering) throws IOException
    {
        writeCanonical(indexedValue, clustering);
        return ByteBuffer.wrap(scratch.toByteArray());
    }

    // Write the canonical bytes of one entry into the scratch buffer.  The bytes are the indexed
    // value and every index-clustering component.  Both passes and the repair call this, so their
    // bytes are provably identical.
    private void writeCanonical(ByteBuffer indexedValue, Clustering<?> clustering) throws IOException
    {
        scratch.clear();
        writeSegment(scratch, indexedValue);
        scratch.writeInt(clustering.size());
        for (int i = 0; i < clustering.size(); i++)
        {
            ByteBuffer component = clustering.bufferAt(i);
            // Keep a null component distinct from an empty one.
            if (component == null)
                scratch.writeInt(-1);
            else
                writeSegment(scratch, component);
        }
    }

    private static void writeSegment(DataOutputBuffer out, ByteBuffer value) throws IOException
    {
        out.writeInt(value.remaining());
        out.write(value.duplicate());
    }

    // A sink for the entries a base row implies.
    @FunctionalInterface
    private interface ExpectedSink
    {
        void accept(ByteBuffer indexedValue, Clustering<?> indexClustering, LivenessInfo info);
    }

    // Folds each entry into the current partition's bucket.  The bucket field is set per partition,
    // so the verify pass reuses one sink and allocates nothing per partition.
    private final class FoldingSink implements ExpectedSink
    {
        private final IndexConsistencyDigest digest;
        private int bucket;

        private FoldingSink(IndexConsistencyDigest digest)
        {
            this.digest = digest;
        }

        public void accept(ByteBuffer indexedValue, Clustering<?> indexClustering, LivenessInfo info)
        {
            foldCanonical(bucket, indexedValue, indexClustering, digest);
        }
    }

    // A base-implied entry, cloned to the heap so it survives the read iterator's close.
    private static final class ExpectedEntry
    {
        private final ByteBuffer indexedValue;
        private final Clustering<?> indexClustering;
        private final LivenessInfo info;

        private ExpectedEntry(ByteBuffer indexedValue, Clustering<?> indexClustering, LivenessInfo info)
        {
            this.indexedValue = indexedValue;
            this.indexClustering = indexClustering;
            this.info = info;
        }
    }

    // An entry the index holds, cloned to the heap.  The timestamp lets a repair tombstone beat it.
    private static final class ActualEntry
    {
        private final ByteBuffer indexedValue;
        private final Clustering<?> indexClustering;
        private final long timestamp;

        private ActualEntry(ByteBuffer indexedValue, Clustering<?> indexClustering, long timestamp)
        {
            this.indexedValue = indexedValue;
            this.indexClustering = indexClustering;
            this.timestamp = timestamp;
        }
    }
}
