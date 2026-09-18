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
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Computes and compares per-token-range digests for a legacy secondary index,
 * to find where the index has drifted from its base table on this node.
 *
 * Two digests are built over the same canonical tuple (indexed value, base
 * partition key, base clustering):
 *
 *  - base-expected: the entries the base rows currently imply.
 *  - index-actual: the entries the index physically holds.
 *
 * A bucket differs exactly when the index does not match the base for that token
 * range.  This finds both a missing entry and a stale entry (the delete no-op).
 *
 * This prototype reads the current merged view of each table with a local range
 * read.  The merge applies tombstones across SSTables and the memtable, so a
 * deleted base row does not count as live.  A per-SSTable scan cannot do this: the
 * data and its later tombstone sit in different SSTables.
 *
 * It supports a COMPOSITES index on a single regular column, which is the common
 * case.  The incremental, metadata-carried digest (kept current on the write and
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

    public IndexConsistencyChecker(CassandraIndex index, int numBuckets)
    {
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
        IndexConsistencyDigest baseExpected = computeBaseExpected();
        IndexConsistencyDigest indexActual = computeIndexActual();
        return new Result(baseExpected, indexActual, baseExpected.divergentBuckets(indexActual));
    }

    /**
     * Repair the index so it matches the base again.
     *
     * A plain rebuild does not fix a stale entry.  The legacy full rebuild only
     * derives entries from the base and adds them; it never clears the index first.
     * So a stale entry from a delete no-op survives a rebuild.  This prototype
     * therefore clears the index backing table, then rebuilds it from the base.
     * That removes stale entries and adds missing ones.
     *
     * The digest-scoped, targeted rebuild of only the divergent token ranges is the
     * next optimization; the verify above already localizes the work.
     */
    public void repair()
    {
        indexCfs.truncateBlockingWithoutSnapshot();
        baseCfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index.getIndexMetadata().name));
    }

    private IndexConsistencyDigest computeBaseExpected()
    {
        long nowInSec = FBUtilities.nowInSeconds();
        IndexConsistencyDigest digest = new IndexConsistencyDigest(numBuckets);
        PartitionRangeReadCommand command = fullRangeRead(baseCfs);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    DecoratedKey baseKey = partition.partitionKey();
                    int bucket = bucketFor(baseKey.getToken());
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (!(unfiltered instanceof Row))
                            continue;
                        Row row = (Row) unfiltered;
                        Cell<?> cell = row.getCell(indexedColumn);
                        if (cell == null || !cell.isLive(nowInSec))
                            continue;
                        digest.fold(bucket, canonicalBytes(cell.buffer(), baseKey.getKey(), row.clustering()));
                    }
                }
            }
        }
        return digest;
    }

    private IndexConsistencyDigest computeIndexActual()
    {
        long nowInSec = FBUtilities.nowInSeconds();
        IndexConsistencyDigest digest = new IndexConsistencyDigest(numBuckets);
        // An index table is hidden: it is not addressable through the normal read path, so a
        // range read resolves to the base table.  Read the index CFS directly instead.  Merge
        // its SSTable scanners, which reconciles cells across SSTables and drops a cell that a
        // later tombstone shadows.  The caller flushes the index first, so the memtable is empty.
        List<ISSTableScanner> scanners = new ArrayList<>();
        for (SSTableReader sstable : indexCfs.getLiveSSTables())
            scanners.add(sstable.getScanner());
        if (scanners.isEmpty())
            return digest;
        try (UnfilteredPartitionIterator partitions = UnfilteredPartitionIterators.merge(scanners, null))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    // The index partition key is the indexed value.
                    ByteBuffer indexedValue = partition.partitionKey().getKey();
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (!(unfiltered instanceof Row))
                            continue;
                        Row row = (Row) unfiltered;
                        // A present entry is a live primary-key row with no cells; a deleted
                        // entry is an empty deleted row, which we skip.
                        if (!row.primaryKeyLivenessInfo().isLive(nowInSec))
                            continue;
                        Clustering<?> clustering = row.clustering();
                        // Index clustering is [base partition key, base clustering...].
                        ByteBuffer baseKey = clustering.bufferAt(0);
                        int bucket = bucketFor(basePartitioner.getToken(baseKey));
                        digest.fold(bucket, canonicalBytesFromIndexClustering(indexedValue, clustering));
                    }
                }
            }
        }
        return digest;
    }

    // Build a full-table local read for a CFS.  The read merges all SSTables and the
    // memtable, so tombstones apply and only the current live view remains.  The range
    // uses the CFS partitioner: an index CFS runs on a LocalPartitioner, which does not
    // match the partitioner its schema metadata reports.
    private static PartitionRangeReadCommand fullRangeRead(ColumnFamilyStore cfs)
    {
        long nowInSec = FBUtilities.nowInSeconds();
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
        double pos = splitter.positionInRange(token, fullRange);
        if (pos < 0)
            return 0;
        int bucket = (int) (pos * numBuckets);
        return bucket >= numBuckets ? numBuckets - 1 : bucket;
    }

    // Canonical bytes from a base row: indexed value, base partition key, then the base clustering.
    private ByteBuffer canonicalBytes(ByteBuffer indexedValue, ByteBuffer baseKey, ClusteringPrefix<?> baseClustering)
    {
        List<ByteBuffer> clustering = new ArrayList<>(baseClustering.size());
        for (int i = 0; i < baseClustering.size(); i++)
            clustering.add(baseClustering.bufferAt(i));
        return canonicalBytes(indexedValue, baseKey, clustering);
    }

    // Canonical bytes from an index entry: the clustering holds [base key, base clustering...].
    private ByteBuffer canonicalBytesFromIndexClustering(ByteBuffer indexedValue, Clustering<?> indexClustering)
    {
        ByteBuffer baseKey = indexClustering.bufferAt(0);
        List<ByteBuffer> clustering = new ArrayList<>(Math.max(0, indexClustering.size() - 1));
        for (int i = 1; i < indexClustering.size(); i++)
            clustering.add(indexClustering.bufferAt(i));
        return canonicalBytes(indexedValue, baseKey, clustering);
    }

    // Both sides call this, so identical logical entries produce identical bytes.
    private ByteBuffer canonicalBytes(ByteBuffer indexedValue, ByteBuffer baseKey, List<ByteBuffer> baseClustering)
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writeSegment(out, indexedValue);
            writeSegment(out, baseKey);
            out.writeInt(baseClustering.size());
            for (ByteBuffer component : baseClustering)
                writeSegment(out, component);
            return out.asNewBuffer();
        }
        catch (IOException e)
        {
            throw new RuntimeException("failed to build canonical index-entry bytes", e);
        }
    }

    private static void writeSegment(DataOutputBuffer out, ByteBuffer value) throws IOException
    {
        out.writeInt(value.remaining());
        out.write(value.duplicate());
    }
}
