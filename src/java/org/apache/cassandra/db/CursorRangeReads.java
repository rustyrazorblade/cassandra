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

package org.apache.cassandra.db;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.io.sstable.PartitionDescriptor;
import org.apache.cassandra.io.sstable.SSTableCursorReader;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReader.PartitionPositionBounds;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.DONE;

/**
 * The cross-partition driver that turns a partition-range read into a multi-partition
 * {@link UnfilteredPartitionIterator} served by the cursor path.
 *
 * <p>The single-partition cursor merge core already merges the sstable + memtable legs of one
 * partition ({@link CursorReads#openLeg} opens a leg by key, {@link CursorReads#completeSingleLeg}
 * finishes a lone sstable leg, {@link CursorReads#mergeLegs} k-way merges two or more legs). This
 * class is the driver above it. Its only new job is cross-partition ordering, the same ordering the
 * cursor compaction path already does across sstables:
 * <ul>
 *   <li>it holds one bounded {@link SSTableCursorReader} "scout" per candidate sstable, walking its
 *       range segment partition header by partition header;</li>
 *   <li>it holds each memtable's range {@link UnfilteredPartitionIterator} as a peekable source;</li>
 *   <li>on each step it finds the least partition key across all source heads (token order), collects
 *       the sources sitting on that key, and runs the existing per-partition merge for just those
 *       sources, emitting one {@link UnfilteredRowIterator} for the partition.</li>
 * </ul>
 *
 * <p>Empty and static-row filtering is inherited, not re-implemented: for an sstable partition the
 * per-partition machinery ({@code completeSingleLeg}/{@code mergeLegs}) drops empty rows via
 * {@code row.isEmpty()} just as the single-partition read does, so a static-declaring table with
 * sparse statics matches the iterator path; memtable-only partitions come pre-filtered from the
 * memtable's own iterator.
 *
 * <p>A wrap-around key range is handled by {@link AbstractBounds#unwrap()}: the key range is
 * unwrapped into non-wrapping pieces before the per-sstable byte segments are computed with
 * {@link SSTableReader#getPositionsForBoundsIterator}, so a genuine wrap-around produces the two
 * segments the iterator scanner would produce rather than a single truncated one.
 *
 * <p>Scope: forward-only, single-slice per-partition filter. Both are guaranteed by the range gate
 * {@link CursorReads#isReadSupported(PartitionRangeReadCommand, ColumnFamilyStore, Collection)}; this
 * driver does not re-check them.
 */
public final class CursorRangeReads
{
    private CursorRangeReads() {}

    /** Number of range reads the cursor path has served (one per {@link #rangeIterator} built). Lets a
     *  test prove the cursor path actually engaged, including for an empty range that opens no leg. */
    private static final AtomicLong RANGE_READS_SERVED = new AtomicLong();

    public static long rangeReadsServed()
    {
        return RANGE_READS_SERVED.get();
    }

    /**
     * Builds the multi-partition cursor iterator for a range read.
     *
     * @param sstables          the candidate sstables selected for the command's key range (as the
     *                          iterator path selects them: {@code cfs.select(View.selectLive(keyRange)).sstables})
     * @param memtableIterators each memtable's {@code partitionIterator(columnFilter, dataRange)}
     *                          over the same range, in the merge input order the iterator path uses
     *                          (memtables first); ownership passes to the returned iterator
     */
    public static UnfilteredPartitionIterator rangeIterator(PartitionRangeReadCommand command,
                                                            ColumnFamilyStore cfs,
                                                            Collection<SSTableReader> sstables,
                                                            List<UnfilteredPartitionIterator> memtableIterators,
                                                            SSTableReadsListener listener)
    {
        TableMetadata metadata = cfs.metadata();
        // Unwrap defends against a genuine wrap-around key range: each piece is non-wrapping, so the
        // per-sstable byte segments match the iterator scanner's two-piece handling.
        List<AbstractBounds<PartitionPosition>> unwrapped = new ArrayList<>(command.dataRange().keyRange().unwrap());

        List<ScoutSource> scouts = new ArrayList<>(sstables.size());
        List<MemtableSource> memtables = new ArrayList<>(memtableIterators.size());
        try
        {
            for (UnfilteredPartitionIterator memtableIterator : memtableIterators)
                memtables.add(new MemtableSource(memtableIterator));
            for (SSTableReader sstable : sstables)
            {
                List<PartitionPositionBounds> bounds = new ArrayList<>(sstable.getPositionsForBoundsIterator(unwrapped.iterator()));
                if (bounds.isEmpty())
                {
                    // No key in the range touches this sstable, so it opens no scout. The iterator
                    // range path still fires the once-per-sstable read-count notification for every
                    // selected sstable. Fire it here too, so the per-sstable read count matches.
                    listener.onScanningStarted(sstable);
                    continue;
                }
                // unwrap() can return the range pieces high-token-first for a genuine wrap-around, so
                // the byte segments can come back out of disk order. Sort them by start position so
                // the scout's single cursor walks the segments forward, which it requires.
                bounds.sort(Comparator.comparingLong(b -> b.lowerPosition));
                scouts.add(new ScoutSource(sstable, bounds, listener));
            }
            RANGE_READS_SERVED.incrementAndGet();
            return new RangePartitionMerger(command, metadata, listener, scouts, memtables);
        }
        catch (RuntimeException | Error e)
        {
            for (ScoutSource scout : scouts)
                scout.close();
            for (MemtableSource memtable : memtables)
                memtable.close();
            throw e;
        }
    }

    /**
     * The cross-partition driver. Lazily emits one {@link UnfilteredRowIterator} per partition, in
     * token order, by merging just the sources that sit on the current least key.
     */
    private static final class RangePartitionMerger extends AbstractUnfilteredPartitionIterator
    {
        private final PartitionRangeReadCommand command;
        private final TableMetadata metadata;
        private final ColumnFilter columnFilter;
        private final SSTableReadsListener listener;
        private final List<ScoutSource> scouts;
        private final List<MemtableSource> memtables;
        /** one shared value-transfer scratch across the whole range, reused per partition. */
        private final CursorReads.ValueTransfer transfer = new CursorReads.ValueTransfer();

        private UnfilteredRowIterator next;
        private boolean closed;

        RangePartitionMerger(PartitionRangeReadCommand command, TableMetadata metadata, SSTableReadsListener listener,
                             List<ScoutSource> scouts, List<MemtableSource> memtables)
        {
            this.command = command;
            this.metadata = metadata;
            this.columnFilter = command.columnFilter();
            this.listener = listener;
            this.scouts = scouts;
            this.memtables = memtables;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public boolean hasNext()
        {
            if (next != null)
                return true;
            if (closed)
                return false;
            next = computeNext();
            return next != null;
        }

        @Override
        public UnfilteredRowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            UnfilteredRowIterator result = next;
            next = null;
            return result;
        }

        private UnfilteredRowIterator computeNext()
        {
            while (true)
            {
                DecoratedKey minKey = leastHeadKey();
                if (minKey == null)
                    return null;

                Slices slices = command.clusteringIndexFilter(minKey).getSlices(metadata);

                List<CursorReads.PendingLeg> sstableLegs = new ArrayList<>(scouts.size());
                List<UnfilteredRowIterator> memtableIters = new ArrayList<>(memtables.size());
                try
                {
                    // Gather sstable legs whose scout sits on minKey; advance those scouts past it.
                    for (ScoutSource scout : scouts)
                    {
                        DecoratedKey head = scout.peek();
                        if (head != null && head.compareTo(minKey) == 0)
                        {
                            // NOOP listener: the once-per-sstable read-count notification is fired by
                            // the scout when it starts scanning, so this per-partition re-seek must
                            // not fire it again and inflate the count.
                            CursorReads.PendingLeg leg = CursorReads.openLeg(scout.sstable, metadata, minKey, slices,
                                                                             columnFilter, SSTableReadsListener.NOOP_LISTENER, transfer);
                            scout.advance();
                            if (leg != null)
                                sstableLegs.add(leg);
                        }
                    }

                    // Gather memtable partition iterators on minKey; consume them from their sources.
                    for (MemtableSource memtable : memtables)
                    {
                        DecoratedKey head = memtable.peek();
                        if (head != null && head.compareTo(minKey) == 0)
                            memtableIters.add(memtable.consume());
                    }
                }
                catch (RuntimeException | Error e)
                {
                    // The legs and iterators opened so far are not yet owned by a returned iterator.
                    // Close them before the exception unwinds; close() reaches only the scouts and
                    // memtable sources, not these in-flight locals.
                    CursorReads.closeAllQuietly(sstableLegs);
                    CursorReads.closeAllQuietly(memtableIters);
                    throw e;
                }

                // Every source on this key resolved to nothing (all legs pruned). Skip the key and
                // move to the next; returning null here would end the whole scan early.
                if (sstableLegs.isEmpty() && memtableIters.isEmpty())
                    continue;

                return mergePartition(minKey, slices, sstableLegs, memtableIters);
            }
        }

        /**
         * Runs the per-partition merge for the sources found on one key. Reuses the single-partition
         * core exactly: a lone sstable leg finishes on {@link CursorReads#completeSingleLeg}; any
         * combination of >= 2 legs (memtable legs first, mirroring the object merge's input order)
         * runs {@link CursorReads#mergeLegs}; a memtable-only partition takes the object path, since
         * the cursor merge core requires at least one sstable leg.
         *
         * A reversed read (ORDER BY ... DESC) takes the reverse branch below.  The cursor merge core
         * walks forward only, so it cannot serve a reversed read; instead each sstable leg finishes
         * as a lazy reverse iterator and the legs reconcile in the shared object merge.
         */
        private UnfilteredRowIterator mergePartition(DecoratedKey key, Slices slices,
                                                     List<CursorReads.PendingLeg> sstableLegs,
                                                     List<UnfilteredRowIterator> memtableIters)
        {
            if (sstableLegs.isEmpty())
            {
                // memtable-only partition: no sstable leg for the cursor core to attribute to.  The
                // memtable iterators already carry the read's clustering direction (they are built
                // from the command's dataRange), and the object merge composes descending inputs
                // natively, so this branch is correct for a forward or a reversed read.
                if (memtableIters.size() == 1)
                    return memtableIters.get(0);
                return UnfilteredRowIterators.merge(memtableIters);
            }

            if (command.isReversed())
                return mergePartitionReversed(sstableLegs, memtableIters);

            if (memtableIters.isEmpty() && sstableLegs.size() == 1)
                return CursorReads.completeSingleLeg(sstableLegs.get(0));

            List<CursorReads.MergeLeg> allLegs = new ArrayList<>(memtableIters.size() + sstableLegs.size());
            for (UnfilteredRowIterator memtableIter : memtableIters)
                allLegs.add(new MemtableMergeLeg(memtableIter, slices));
            allLegs.addAll(sstableLegs);
            return CursorReads.mergeLegs(allLegs, metadata, key, slices, columnFilter, null, null);
        }

        /**
         * Reverse (ORDER BY ... DESC) counterpart of the forward per-partition merge, mirroring the
         * single-partition reversed path exactly.  The cursor-level merge ({@link CursorReads#mergeLegs})
         * walks forward only, so a reversed read cannot use it.  Instead each sstable leg finishes as a
         * lazy reverse iterator ({@link CursorReads#completeSingleLegReversed}), and those legs
         * reconcile with the already-reversed memtable iterators in the shared object merge, which
         * composes descending inputs natively.  Memtable iterators come first, mirroring the object
         * merge's input order.
         */
        private UnfilteredRowIterator mergePartitionReversed(List<CursorReads.PendingLeg> sstableLegs,
                                                             List<UnfilteredRowIterator> memtableIters)
        {
            if (memtableIters.isEmpty() && sstableLegs.size() == 1)
                return CursorReads.completeSingleLegReversed(sstableLegs.get(0));

            List<UnfilteredRowIterator> reverseLegs = new ArrayList<>(memtableIters.size() + sstableLegs.size());
            reverseLegs.addAll(memtableIters);
            for (CursorReads.PendingLeg leg : sstableLegs)
                reverseLegs.add(CursorReads.completeSingleLegReversed(leg));
            return UnfilteredRowIterators.merge(reverseLegs);
        }

        /** The least partition key across every source head, or null when all sources are drained. */
        private DecoratedKey leastHeadKey()
        {
            DecoratedKey min = null;
            for (ScoutSource scout : scouts)
            {
                DecoratedKey head = scout.peek();
                if (head != null && (min == null || head.compareTo(min) < 0))
                    min = head;
            }
            for (MemtableSource memtable : memtables)
            {
                DecoratedKey head = memtable.peek();
                if (head != null && (min == null || head.compareTo(min) < 0))
                    min = head;
            }
            return min;
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            if (next != null)
            {
                next.close();
                next = null;
            }
            for (ScoutSource scout : scouts)
                scout.close();
            for (MemtableSource memtable : memtables)
                memtable.close();
        }
    }

    /**
     * A peekable walk of one sstable's range segment, surfacing partition keys in token order. It
     * reads only partition headers and skips each partition body; the actual per-partition read is
     * done by a fresh {@link CursorReads#openLeg} cursor when the driver decides this sstable
     * participates in the current key's merge.
     */
    private static final class ScoutSource
    {
        final SSTableReader sstable;
        private final SSTableCursorReader cursor;
        private final PartitionDescriptor header;
        private final SSTableReadsListener listener;
        private int state;
        private boolean scanningNotified;
        private DecoratedKey current; // the peeked key (header read, body not yet skipped), or null

        ScoutSource(SSTableReader sstable, List<PartitionPositionBounds> bounds, SSTableReadsListener listener)
        {
            this.sstable = sstable;
            this.listener = listener;
            // null disk access mode: same choice PendingLeg.open makes for its per-partition cursor.
            this.cursor = new SSTableCursorReader(sstable, bounds, null);
            this.header = new PartitionDescriptor(sstable.getPartitioner().createReusableKey(0));
            this.state = cursor.state();
        }

        /** The current head key without consuming the partition, or null at the end of the segment. */
        DecoratedKey peek()
        {
            if (current != null)
                return current;
            if (state == DONE)
                return null;
            if (!scanningNotified)
            {
                // Once per sstable, when the scan actually starts, exactly like
                // SSTableScanner.createIterator fires it for the iterator range path.
                listener.onScanningStarted(sstable);
                scanningNotified = true;
            }
            state = cursor.readPartitionHeader(header);
            // clone: the descriptor's key is reused on the next header load, but the driver keeps
            // this key parked across steps while it decides which source wins.
            current = sstable.getPartitioner().decorateKey(ByteBufferUtil.clone(header.key().getKey()));
            return current;
        }

        /** Skips the peeked partition's body, advancing the scout to the next partition header. */
        void advance()
        {
            // Stop at the sstable's last key.  For an sstable opened early, the byte range can run
            // past it into partitions not yet in the index, the last one only partly written.  The
            // iterator path stops here too: SSTableScanner.makeBounds clamps to getLast().
            if (current != null && current.compareTo(sstable.getLast()) >= 0)
            {
                state = DONE;
                current = null;
                return;
            }
            state = cursor.skipPartition();
            current = null;
        }

        void close()
        {
            cursor.close();
        }
    }

    /**
     * A peekable wrapper over one memtable's range {@link UnfilteredPartitionIterator}. Holds the
     * current partition so the driver can compare its key without advancing, honouring the
     * partition-iterator contract (a returned partition is valid only until the next {@code next()}).
     */
    private static final class MemtableSource
    {
        private final UnfilteredPartitionIterator iter;
        private UnfilteredRowIterator current;

        MemtableSource(UnfilteredPartitionIterator iter)
        {
            this.iter = iter;
        }

        DecoratedKey peek()
        {
            if (current == null && iter.hasNext())
                current = iter.next();
            return current == null ? null : current.partitionKey();
        }

        /** Hands off the current partition; ownership passes to the caller. */
        UnfilteredRowIterator consume()
        {
            UnfilteredRowIterator result = current;
            current = null;
            return result;
        }

        void close()
        {
            if (current != null)
            {
                current.close();
                current = null;
            }
            iter.close();
        }
    }
}
