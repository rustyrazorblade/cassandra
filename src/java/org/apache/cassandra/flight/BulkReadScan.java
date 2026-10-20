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

package org.apache.cassandra.flight;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.annotations.VisibleForTesting;

import org.apache.arrow.flight.BackpressureStrategy;
import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CursorRangeScan;
import org.apache.cassandra.db.CursorReadUnsupportedException;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.ReconciledRowFilter;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.metrics.BulkReadMetrics;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * One split of a bulk read: the statement's range read on the cursor path only, into Arrow batches.
 *
 * <p>The read is the {@link PartitionRangeReadCommand} the CQL statement makes for this node at CL
 * ONE, with no paging, no read size tracking and no reconciliation.  It runs through
 * {@link CursorRangeScan}, which refuses what the cursor path cannot serve; the split then fails
 * with {@code unsupported}.  It never falls back to the iterator path, and fails if the scan ever
 * took a partition from an iterator.
 *
 * <p>A batch is sent when its values reach {@code bulk_read_batch_size}, or at
 * {@value #MAX_BATCH_ROWS} rows: after the partition ends, between two segments of the scan, or
 * before the next row when one partition fills the batch.  So a batch that ends on a partition
 * boundary names that partition as complete, as the mock server does, and a slow client holds no
 * memtable or sstable unless one partition is larger than a batch.  The scan ends its segment, and
 * so releases the memtables and sstables it holds, between partitions only.  Cell values are
 * written to the vectors as the scan gives them; a row the scan abandons, or one with no live data,
 * is rolled back in every vector, so it leaves nothing in them.
 */
final class BulkReadScan implements ArrowRangeReadSink.Batches
{
    private static final Logger logger = LoggerFactory.getLogger(BulkReadScan.class);

    /** A batch is sent at this many rows too, so narrow rows still come in batches of a usual size. */
    static final int MAX_BATCH_ROWS = 65536;

    private final BulkReadStatement statement;
    private final CursorRangeScan scan;
    private final ServerStreamListener listener;
    private final long nowInSec;
    private final boolean staticOnlyPartitionsReturned;
    private final long batchBytes;
    private final long clientTimeoutMillis;
    private final BackpressureStrategy backpressure = new BackpressureStrategy.CallbackBackpressureStrategy();

    /** How many times a split waited for its client to take a batch. */
    @VisibleForTesting
    static final AtomicLong clientWaits = new AtomicLong();

    private BufferAllocator allocator;
    private VectorSchemaRoot root;
    private ArrowRowWriter writer;
    private ArrowRangeReadSink sink;
    private boolean sendBeforeNextRow;
    private long completeRows;
    /** The last complete partition so far: whether there is one, its token and its key. */
    private boolean hasLastComplete;
    private long lastCompleteToken;
    private byte[] lastCompleteKey = new byte[64];
    private int lastCompleteKeyLength;
    private boolean partitionEndedInBatch;
    private long rowsSent;
    private long batchesSent;

    private BulkReadScan(BulkReadStatement statement, CursorRangeScan scan, ServerStreamListener listener, long nowInSec,
                         boolean staticOnlyPartitionsReturned)
    {
        this.statement = statement;
        this.scan = scan;
        this.listener = listener;
        this.nowInSec = nowInSec;
        this.staticOnlyPartitionsReturned = staticOnlyPartitionsReturned;
        this.batchBytes = DatabaseDescriptor.getBulkReadBatchSize();
        this.clientTimeoutMillis = DatabaseDescriptor.getBulkReadClientTimeoutMillis();
    }

    /** The read of a split: a range read command, and the partitions it keeps when the statement names them. */
    static final class SplitRead
    {
        final PartitionRangeReadCommand command;
        /** Null, or the partitions the statement restricts its partition key to. */
        final ReconciledRowFilter partitions;

        SplitRead(PartitionRangeReadCommand command, ReconciledRowFilter partitions)
        {
            this.command = command;
            this.partitions = partitions;
        }
    }

    /**
     * The read of the split: the statement's range read with the bound values, starting after
     * {@code startAfter} when it is given.  A statement that restricts every partition key column with
     * = or IN, which CQL reads as single partitions, reads the range from its first to its last
     * partition and keeps only those.  Null when the range holds nothing to read.
     */
    static SplitRead read(SelectStatement select, List<ByteBuffer> values, long nowInSec, ByteBuffer startAfter)
    {
        ReadQuery query;
        try
        {
            query = select.getQuery(QueryOptions.forInternalCalls(ConsistencyLevel.ONE, values), nowInSec);
        }
        catch (InvalidRequestException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
        if (query instanceof SinglePartitionReadCommand.Group)
        {
            List<SinglePartitionReadCommand> partitions = ((SinglePartitionReadCommand.Group) query).queries;
            if (partitions.isEmpty())
                return null;
            List<DecoratedKey> keys = new ArrayList<>(partitions.size());
            for (SinglePartitionReadCommand partition : partitions)
                keys.add(partition.partitionKey());
            keys.sort(DecoratedKey::compareTo);
            SinglePartitionReadCommand first = partitions.get(0);
            DataRange range = new DataRange(new Bounds<>(keys.get(0), keys.get(keys.size() - 1)), first.clusteringIndexFilter());
            PartitionRangeReadCommand command = PartitionRangeReadCommand.create(first.metadata(), nowInSec, first.columnFilter(), first.rowFilter(),
                                                                                 query.limits(), range, first.potentialTxnConflicts());
            command = startAfter(command, startAfter);
            return command == null ? null : new SplitRead(command, new PartitionKeys(keys));
        }
        PartitionRangeReadCommand command = command(query);
        if (command == null)
            return null;
        command = startAfter(command, startAfter);
        return command == null ? null : new SplitRead(command, null);
    }

    private static PartitionRangeReadCommand command(ReadQuery query)
    {
        if (!(query instanceof PartitionRangeReadCommand))
        {
            if (query.isEmpty())
                return null;
            throw BulkReadException.unsupported("The statement does not read a token range: " + query.getClass().getSimpleName());
        }
        return (PartitionRangeReadCommand) query;
    }

    /** {@code command} after the partition {@code startAfter}, or {@code command} when it is null; null when nothing is left. */
    private static PartitionRangeReadCommand startAfter(PartitionRangeReadCommand command, ByteBuffer startAfter)
    {
        if (startAfter == null)
            return command;

        DecoratedKey after = command.metadata().partitioner.decorateKey(startAfter);
        AbstractBounds<PartitionPosition> range = command.dataRange().keyRange();
        if (!range.contains(after))
            throw BulkReadException.unsupported("The " + FlightSqlContract.START_AFTER_PARTITION_KEY_HEADER
                                                + " partition is not in the split's token range");
        if (after.equals(range.right))
            return null;
        // as CursorRangeScan reads on after a yield
        AbstractBounds<PartitionPosition> rest = range instanceof Range || range instanceof Bounds
                                                 ? new Range<>(after, range.right)
                                                 : new ExcludingBounds<>(after, range.right);
        return command.forSubRange(rest, false);
    }

    /**
     * Opens the split's scan, or throws {@code unsupported} when the cursor path cannot serve it.
     * Returns null when there is nothing to read.
     */
    static BulkReadScan open(BulkReadStatement statement, SelectStatement select, List<ByteBuffer> values, ByteBuffer startAfter,
                             long nowInSec, ServerStreamListener listener)
    {
        SplitRead read = read(select, values, nowInSec, startAfter);
        CursorRangeScan scan = null;
        if (read != null)
        {
            try
            {
                // a bulk read reads whole token ranges: it never fails on tombstone_failure_threshold
                scan = CursorRangeScan.open(read.command, read.partitions, false);
            }
            catch (CursorReadUnsupportedException e)
            {
                throw BulkReadException.unsupported("The cursor read path cannot serve this read: " + e.getMessage());
            }
        }
        return new BulkReadScan(statement, scan, listener, nowInSec, select.getRestrictions().returnStaticContentOnPartitionWithNoRows());
    }

    /** Keeps the partitions of the given keys, and every row of them. */
    private static final class PartitionKeys implements ReconciledRowFilter
    {
        private final List<DecoratedKey> keys;

        PartitionKeys(List<DecoratedKey> sortedKeys)
        {
            this.keys = sortedKeys;
        }

        @Override
        public boolean partitionMatches(DecoratedKey key, Row purgedStaticRow)
        {
            return Collections.binarySearch(keys, key, DecoratedKey::compareTo) >= 0;
        }

        @Override
        public boolean hasRowLevelExpressions()
        {
            return false;
        }

        @Override
        public boolean filtersClustering()
        {
            return false;
        }

        @Override
        public void startRow(Clustering<?> clustering)
        {
        }

        @Override
        public boolean filtersColumn(ColumnMetadata column)
        {
            return false;
        }

        @Override
        public void cell(ColumnMetadata column, CellPath path, ByteBuffer value, boolean live)
        {
        }

        @Override
        public void complexColumnWritten(ColumnMetadata column)
        {
        }

        @Override
        public boolean rowMatches(boolean survivesPurgeAll, boolean noDeletion)
        {
            return true;
        }
    }

    /** The CQL types of the outputs, for the row writer. */
    static List<AbstractType<?>> outputTypes(BulkReadStatement statement)
    {
        List<AbstractType<?>> types = new ArrayList<>(statement.outputs.size());
        for (BulkReadStatement.Output o : statement.outputs)
        {
            switch (o.kind)
            {
                case TOKEN:
                case WRITETIME:
                    types.add(LongType.instance);
                    break;
                case TTL:
                    types.add(Int32Type.instance);
                    break;
                default:
                    types.add(o.column.type);
            }
        }
        return types;
    }

    /**
     * The rows a batch is expected to hold, to size the vectors once for the whole split: the batch
     * size over the row size the sink counts (each value, or 16 bytes for one of variable length, plus
     * 4), at most {@value #MAX_BATCH_ROWS}.  A batch of larger rows grows the vectors once.
     */
    static int batchRows(BulkReadStatement statement, long batchBytes)
    {
        long rowBytes = 0;
        for (AbstractType<?> type : outputTypes(statement))
        {
            int fixed = type.valueLengthIfFixed();
            rowBytes += (fixed > 0 ? fixed : 16) + 4;
        }
        return (int) Math.max(16, Math.min(MAX_BATCH_ROWS, batchBytes / Math.max(1, rowBytes)));
    }

    /** Runs the split to its end on the calling thread, a bulk read stage thread.  Reports every outcome to the listener. */
    void run(BufferAllocator parent)
    {
        long started = nanoTime();
        boolean sent = false;
        FlightRuntimeException failure = null;
        try
        {
            allocator = parent.newChildAllocator("bulk-read-split", 0, Long.MAX_VALUE);
            root = VectorSchemaRoot.create(statement.resultSchema(), allocator);
            int rows = batchRows(statement, batchBytes);
            for (FieldVector vector : root.getFieldVectors())
                vector.setInitialCapacity(rows);
            root.allocateNew();
            writer = new ArrowRowWriter(root, outputTypes(statement));
            sink = new ArrowRangeReadSink(statement, nowInSec, staticOnlyPartitionsReturned, writer, this,
                                          DatabaseDescriptor.getBulkReadYieldBytes(), DatabaseDescriptor.getBulkReadYieldIntervalMillis());
            backpressure.register(listener);
            listener.start(root);
            if (scan != null)
                scanToEnd();
            send(true);
            sent = true;
        }
        catch (ArrowRangeReadSink.StreamCancelled e)
        {
            logger.debug("Bulk read of {} cancelled by the client after {} rows", statement.table, rowsSent);
        }
        catch (BulkReadException e)
        {
            failure = e.toFlightException();
        }
        catch (CursorReadUnsupportedException e)
        {
            failure = FlightErrorReason.UNSUPPORTED.toException("The cursor read path cannot serve this read: " + e.getMessage());
        }
        catch (Throwable t)
        {
            logger.warn("Bulk read of {} failed", statement.table, t);
            failure = FlightErrorReason.READ_FAILURE.toException(String.valueOf(t));
        }
        finally
        {
            if (scan != null)
                BulkReadMetrics.tombstonesScanned.inc(scan.tombstonesScanned());
            close();
        }
        // Free the Arrow memory before the client sees the end: it may then stop the server and close the allocator.
        if (sent)
        {
            listener.completed();
            BulkReadMetrics.latency.update(nanoTime() - started, TimeUnit.NANOSECONDS);
        }
        else if (failure != null)
        {
            listener.error(failure);
        }
    }

    private void scanToEnd()
    {
        while (true)
        {
            CursorRangeScan.ScanEnd end = scan.run(sink);
            if (end == CursorRangeScan.ScanEnd.YIELDED && sendBeforeNextRow)
                send(false);
            if (scan.iteratorLegsOpened() > 0)
                throw new BulkReadException(FlightErrorReason.READ_FAILURE, "The bulk read took " + scan.iteratorLegsOpened()
                                                                            + " partitions from the iterator read path; bulk reads run on the cursor path only");
            if (end == CursorRangeScan.ScanEnd.DONE)
                return;
            if (end == CursorRangeScan.ScanEnd.STOPPED || cancelled())
                throw new ArrowRangeReadSink.StreamCancelled();
        }
    }

    private void close()
    {
        try
        {
            if (root != null)
                root.close();
            if (allocator != null)
                allocator.close();
        }
        catch (RuntimeException e)
        {
            logger.warn("Could not free the Arrow memory of a bulk read split: {}", e.getMessage());
        }
    }

    @Override
    public boolean cancelled()
    {
        return listener.isCancelled();
    }

    @Override
    public void rowWritten(long bytes)
    {
        if (bytes >= batchBytes || writer.rowCount() >= MAX_BATCH_ROWS)
            sendBeforeNextRow = true;
    }

    /** Sends a full batch before the sink writes the next row of the same partition. */
    @Override
    public void beforeRow()
    {
        if (sendBeforeNextRow)
            send(false);
    }

    @Override
    public void partitionEnded(long token, byte[] key, int length)
    {
        if (lastCompleteKey.length < length)
            lastCompleteKey = new byte[Math.max(length, lastCompleteKey.length * 2)];
        System.arraycopy(key, 0, lastCompleteKey, 0, length);
        lastCompleteKeyLength = length;
        lastCompleteToken = token;
        hasLastComplete = true;
        completeRows = writer.rowCount();
        partitionEndedInBatch = true;
    }

    /**
     * A full batch is sent between segments, when the scan holds no memtable or sstable, so a client
     * that is slow to take it does not keep the memtables from being freed.  Only a partition larger
     * than a batch sends one inside a segment.
     */
    @Override
    public boolean wantsYield()
    {
        return sendBeforeNextRow;
    }

    private void send(boolean last)
    {
        int rows = writer.rowCount();
        if (!last && rows == 0)
            return;
        long complete = last ? rows : (partitionEndedInBatch ? completeRows : 0);
        boolean named = (last || partitionEndedInBatch) && hasLastComplete;
        writer.finish();
        byte[] metadata = ArrowRangeReadSink.batchMetadata(complete, named, lastCompleteToken, lastCompleteKey, lastCompleteKeyLength);
        waitForClient();
        ArrowBuf buf = allocator.buffer(metadata.length);
        buf.writeBytes(metadata);
        // putNext takes the metadata buffer
        listener.putNext(buf);
        BulkReadMetrics.rowsReturned.inc(rows);
        BulkReadMetrics.bytesSent.inc(sink.bytes());
        rowsSent += rows;
        batchesSent++;
        writer.reset();
        sink.batchSent();
        sendBeforeNextRow = false;
        partitionEndedInBatch = false;
        completeRows = 0;
    }

    private void waitForClient()
    {
        if (!listener.isReady())
            clientWaits.incrementAndGet();
        switch (backpressure.waitForListener(clientTimeoutMillis))
        {
            case READY:
                return;
            case CANCELLED:
                throw new ArrowRangeReadSink.StreamCancelled();
            case TIMEOUT:
                throw new BulkReadException(FlightErrorReason.CLIENT_TOO_SLOW, "The client did not take the next batch within "
                                                                               + clientTimeoutMillis + " ms");
            default:
                if (listener.isCancelled())
                    throw new ArrowRangeReadSink.StreamCancelled();
        }
    }

    long rowsSent()
    {
        return rowsSent;
    }

    long batchesSent()
    {
        return batchesSent;
    }
}
