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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeReadSink;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.CellValueSource;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.sstable.ClusteringDescriptor;
import org.apache.cassandra.io.sstable.SSTableCursorReader;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.memory.MemoryUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Turns what a {@link org.apache.cassandra.db.CursorRangeScan} reads into the rows of a bulk read
 * statement, the rows a CQL read of the same statement returns: a row with live data becomes one
 * result row, and a partition with live static data and no row becomes one row with null clustering
 * and regular columns, when the statement restricts no clustering or regular column.  Only the
 * selected columns are written.
 *
 * <p>Each cell value goes straight from the scan into its output vector, through
 * {@link ArrowRowWriter#writer}: a value of an sstable is read from the data file into the vector, a
 * value of the memtable is copied from native memory, and the elements of a non-frozen collection or
 * UDT are written one by one.  Nothing is allocated per row or per cell.  The row's other outputs
 * (partition key, clustering, token, static columns, nulls) are written when the row ends.  A row the
 * scan abandons, or one that turns out to have no live data, is rolled back in every vector it was
 * written to.
 *
 * <p>The sink tells its {@link Batches} when a row starts and when it is written, and when a
 * partition ends, so a batch names the last complete partition.  It asks to end the scan's segment
 * after {@code bulk_read_yield_bytes} of values or {@code bulk_read_yield_interval}.
 *
 * <p>Not thread safe.
 */
final class ArrowRangeReadSink implements RangeReadSink
{
    /** Where the rows go: batches of an Arrow stream. */
    interface Batches
    {
        /** Whether the stream was dropped by the client. */
        boolean cancelled();

        /** Called before a row is started; a full batch is sent here. */
        void beforeRow();

        /** A row was written; the batch holds {@code bytes} of values. */
        void rowWritten(long bytes);

        /**
         * A partition ended after the rows written so far.  {@code key} holds its key in its first
         * {@code length} bytes, only during the call.
         */
        void partitionEnded(long token, byte[] key, int length);

        /** Whether the scan should end its segment now, at a partition end, to send a full batch outside it. */
        boolean wantsYield();
    }

    /** Thrown out of the scan when the client dropped the stream. */
    static final class StreamCancelled extends RuntimeException
    {
        StreamCancelled()
        {
            super("The client cancelled the stream", null, false, false);
        }
    }

    private static final int CANCEL_CHECK_ROWS = 1024;
    private static final byte[] EMPTY = ByteArrayUtil.EMPTY_BYTE_ARRAY;
    private static final int[] NONE = new int[0];

    /** What one output column takes its value from. */
    private enum Source { PARTITION_KEY, CLUSTERING, CELL, WRITETIME, TTL, TOKEN }

    /** The kind of a non-frozen collection or UDT column, for writing its cells one by one. */
    private enum Complex { NONE, LIST, SET, MAP, UDT }

    /** A selected column and the outputs that take its value, its WRITETIME and its TTL. */
    private static final class Selected
    {
        final ColumnMetadata column;
        final int[] values;
        final int[] writetimes;
        final int[] ttls;
        final boolean counter;
        final Complex complex;

        // the current row's cells of a non-frozen collection or UDT
        int first;
        int count;
        long bytes;

        // the value in the current partition, for a static column; or, for a non-frozen collection or
        // UDT that is not written directly, the frozen value gathered from the current row's cells,
        // with 4 bytes kept at the head for the element count
        boolean present;
        byte[] value = EMPTY;
        int offset;
        int length;
        long timestamp;
        int ttl;
        long localDeletionTime;

        Selected(ColumnMetadata column, List<Integer> values, List<Integer> writetimes, List<Integer> ttls)
        {
            this.column = column;
            this.values = ints(values);
            this.writetimes = ints(writetimes);
            this.ttls = ints(ttls);
            this.counter = column.type.isCounter();
            AbstractType<?> type = column.type;
            if (!type.isMultiCell())
                complex = Complex.NONE;
            else if (type instanceof ListType)
                complex = Complex.LIST;
            else if (type instanceof SetType)
                complex = Complex.SET;
            else if (type instanceof MapType)
                complex = Complex.MAP;
            else
                complex = Complex.UDT;
        }

        /** Whether the cells are written straight into the output: one value output, and no counter to add up. */
        boolean direct()
        {
            return values.length == 1 && !counter;
        }

        private static int[] ints(List<Integer> list)
        {
            int[] array = new int[list.size()];
            for (int i = 0; i < array.length; i++)
                array[i] = list.get(i);
            return array;
        }
    }

    private final TableMetadata metadata;
    private final long nowInSec;
    private final boolean enforceStrictLiveness;
    private final boolean staticOnlyPartitionsReturned;
    private final ArrowRowWriter writer;
    private final Batches batches;
    private final long yieldBytes;
    private final long yieldNanos;

    private final Source[] sources;
    private final int[] positions;
    private final ArrowValueWriter[] writers;
    /** For each output of a column (its value, WRITETIME or TTL), the column; null for the other outputs. */
    private final Selected[] columnOf;
    /**
     * The selected regular columns in the order a row gives its cells (column order).  A cell finds
     * its column by moving {@link #nextColumn} along them, so a row costs no lookup per cell.
     */
    private final Selected[] rowColumns;
    private final Selected[] staticColumns;
    /** The regular non-frozen collections and UDTs that are not written directly: see {@link #stageComplexCell}. */
    private final Selected[] stagedColumns;
    private final boolean needsClustering;

    /** The outputs written in the current row, so a rolled back row is undone in each of them. */
    private final boolean[] written;
    private final int[] writtenOutputs;
    private int writtenCount;

    private final ValueTarget target = new ValueTarget();
    private final ValueTarget staging = new ValueTarget();
    private ByteBuffer stagedView = ByteBuffer.wrap(EMPTY);

    private long token;
    private byte[] keyBytes = new byte[64];
    private int keyLength;
    private final int[] keyOffsets;
    private final int[] keyLengths;
    private boolean staticLive;
    private long rowsInPartition;

    private int row;
    private boolean rowLive;
    private long rowBytes;
    private int nextColumn;
    private Selected open;
    private byte[] clusteringBytes = new byte[64];
    private int[] clusteringOffsets = NONE;
    private int[] clusteringLengths = NONE;

    private long bytes;
    private long bytesSinceYield;
    private long segmentStartNanos = nanoTime();
    private long rowsSinceCancelCheck;

    ArrowRangeReadSink(BulkReadStatement statement, long nowInSec, boolean staticOnlyPartitionsReturned,
                       ArrowRowWriter writer, Batches batches, long yieldBytes, long yieldMillis)
    {
        this.metadata = statement.table;
        this.nowInSec = nowInSec;
        this.enforceStrictLiveness = metadata.enforceStrictLiveness();
        this.staticOnlyPartitionsReturned = staticOnlyPartitionsReturned;
        this.writer = writer;
        this.batches = batches;
        this.yieldBytes = yieldBytes;
        this.yieldNanos = yieldMillis * 1_000_000L;

        int n = statement.outputs.size();
        sources = new Source[n];
        positions = new int[n];
        writers = new ArrowValueWriter[n];
        columnOf = new Selected[n];
        written = new boolean[n];
        writtenOutputs = new int[n];
        Map<ColumnMetadata, List<List<Integer>>> byColumn = new LinkedHashMap<>();
        boolean clusteringNeeded = false;
        for (int i = 0; i < n; i++)
        {
            writers[i] = writer.writer(i);
            BulkReadStatement.Output output = statement.outputs.get(i);
            switch (output.kind)
            {
                case TOKEN:
                    sources[i] = Source.TOKEN;
                    continue;
                case COLUMN:
                    if (output.column.isPartitionKey())
                    {
                        sources[i] = Source.PARTITION_KEY;
                        positions[i] = output.column.position();
                        continue;
                    }
                    if (output.column.isClusteringColumn())
                    {
                        sources[i] = Source.CLUSTERING;
                        positions[i] = output.column.position();
                        clusteringNeeded = true;
                        continue;
                    }
                    sources[i] = Source.CELL;
                    break;
                case WRITETIME:
                    sources[i] = Source.WRITETIME;
                    break;
                case TTL:
                    sources[i] = Source.TTL;
                    break;
                default:
                    throw BulkReadException.unsupported("Aggregates are not supported on this node yet");
            }
            List<List<Integer>> outputs = byColumn.computeIfAbsent(output.column, c -> List.of(new ArrayList<>(), new ArrayList<>(), new ArrayList<>()));
            outputs.get(sources[i] == Source.CELL ? 0 : sources[i] == Source.WRITETIME ? 1 : 2).add(i);
        }
        this.needsClustering = clusteringNeeded;

        List<Selected> regular = new ArrayList<>();
        List<Selected> statics = new ArrayList<>();
        for (Map.Entry<ColumnMetadata, List<List<Integer>>> e : byColumn.entrySet())
        {
            List<List<Integer>> outputs = e.getValue();
            Selected selected = new Selected(e.getKey(), outputs.get(0), outputs.get(1), outputs.get(2));
            (e.getKey().isStatic() ? statics : regular).add(selected);
            for (List<Integer> list : outputs)
                for (int output : list)
                    columnOf[output] = selected;
        }
        regular.sort((a, b) -> a.column.compareTo(b.column));
        this.rowColumns = regular.toArray(new Selected[0]);
        this.staticColumns = statics.toArray(new Selected[0]);
        List<Selected> staged = new ArrayList<>();
        for (Selected column : regular)
            if (column.complex != Complex.NONE && !column.direct())
                staged.add(column);
        this.stagedColumns = staged.toArray(new Selected[0]);
        int keyColumns = metadata.partitionKeyColumns().size();
        this.keyOffsets = new int[keyColumns];
        this.keyLengths = new int[keyColumns];
    }

    /** Values written so far, for the batch size. */
    long bytes()
    {
        return bytes;
    }

    /** Starts the count for the next batch. */
    void batchSent()
    {
        bytes = 0;
    }

    @Override
    public boolean wantsMore()
    {
        if (batches.cancelled())
            throw new StreamCancelled();
        return true;
    }

    @Override
    public void partitionStart(DecoratedKey key, DeletionTime partitionDeletion, Row staticRow)
    {
        // the key is a view the scan reuses: its bytes are copied
        token = key.getToken().getLongValue();
        readKey(key.getKey());
        rowsInPartition = 0;
        for (Selected column : staticColumns)
            column.present = false;
        staticLive = staticRow.hasLiveData(nowInSec, enforceStrictLiveness);
        if (!staticLive)
            return;
        for (Selected column : staticColumns)
            readStatic(staticRow, column);
    }

    /** Copies the partition key and finds its components. */
    private void readKey(ByteBuffer key)
    {
        int length = key.remaining();
        if (keyBytes.length < length)
            keyBytes = new byte[Math.max(length, keyBytes.length * 2)];
        ByteBufferUtil.copyBytes(key, key.position(), keyBytes, 0, length);
        keyLength = length;
        if (!(metadata.partitionKeyType instanceof CompositeType))
        {
            keyOffsets[0] = 0;
            keyLengths[0] = length;
            return;
        }
        // each component: an unsigned short length, the bytes, an end-of-component byte
        int position = 0;
        for (int i = 0; i < keyOffsets.length; i++)
        {
            int size = ByteArrayUtil.getUnsignedShort(keyBytes, position);
            keyOffsets[i] = position + 2;
            keyLengths[i] = size;
            position += 2 + size + 1;
        }
    }

    /** The static column's value in this partition, as a frozen value for a non-frozen collection or UDT. */
    private void readStatic(Row staticRow, Selected column)
    {
        if (column.complex == Complex.NONE)
        {
            Cell<?> cell = staticRow.getCell(column.column);
            if (cell == null || !cell.isLive(nowInSec))
                return;
            column.present = true;
            column.timestamp = cell.timestamp();
            column.ttl = cell.ttl();
            column.localDeletionTime = cell.localDeletionTime();
            ByteBuffer value = cell.buffer();
            column.offset = 0;
            if (column.counter)
            {
                column.value = append(column.value, 0, CounterContext.instance().total(value, ByteBufferAccessor.instance));
                column.length = 8;
            }
            else
            {
                column.value = append(column.value, 0, value);
                column.length = value.remaining();
            }
            return;
        }
        ComplexColumnData data = staticRow.getComplexColumnData(column.column);
        if (data == null)
            return;
        startFrozen(column);
        for (Cell<?> cell : data)
            if (cell.isLive(nowInSec))
                addFrozen(column, cell.path(), cell.buffer());
        finishFrozen(column);
    }

    @Override
    public void startRow(ClusteringDescriptor descriptor, LivenessInfo liveness, DeletionTime deletion)
    {
        // a full batch is sent before the row writes anything
        batches.beforeRow();
        row = writer.rowCount();
        rowLive = enforceStrictLiveness ? deletion.isLive() && liveness.isLive(nowInSec) : liveness.isLive(nowInSec);
        rowBytes = 0;
        nextColumn = 0;
        open = null;
        if (needsClustering)
            readClustering(descriptor);
    }

    /** Copies the row's clustering and finds its values: the serialized form of {@code ClusteringPrefix.Serializer}. */
    private void readClustering(ClusteringDescriptor descriptor)
    {
        int length = descriptor.clusteringLength();
        if (clusteringBytes.length < length)
            clusteringBytes = new byte[Math.max(length, clusteringBytes.length * 2)];
        System.arraycopy(descriptor.clusteringBytes(), 0, clusteringBytes, 0, length);
        AbstractType<?>[] types = descriptor.clusteringTypes();
        int size = types.length;
        if (clusteringOffsets.length < size)
        {
            clusteringOffsets = new int[size];
            clusteringLengths = new int[size];
        }
        int position = 0;
        for (int offset = 0; offset < size; )
        {
            // a header of two bits per value, null and empty, for each 32 values
            long header = VIntCoding.getUnsignedVInt(clusteringBytes, ByteArrayAccessor.instance, position);
            position += VIntCoding.readLengthOfVInt(clusteringBytes, ByteArrayAccessor.instance, position);
            int limit = Math.min(size, offset + 32);
            for (; offset < limit; offset++)
            {
                if ((header & (1L << (offset * 2) + 1)) != 0)
                {
                    clusteringLengths[offset] = -1;
                    continue;
                }
                if ((header & (1L << (offset * 2))) != 0)
                {
                    clusteringOffsets[offset] = position;
                    clusteringLengths[offset] = 0;
                    continue;
                }
                int valueLength = types[offset].valueLengthIfFixed();
                if (valueLength < 0)
                {
                    valueLength = VIntCoding.getUnsignedVInt32(clusteringBytes, ByteArrayAccessor.instance, position);
                    position += VIntCoding.readLengthOfVInt(clusteringBytes, ByteArrayAccessor.instance, position);
                }
                clusteringOffsets[offset] = position;
                clusteringLengths[offset] = valueLength;
                position += valueLength;
            }
        }
    }

    @Override
    public void complexDeletion(ColumnMetadata column, DeletionTime deletion)
    {
    }

    @Override
    public void cell(ColumnMetadata column, long timestamp, int ttl, long localDeletionTime, CellPath path, CellValueSource value)
    {
        boolean live = localDeletionTime == Cell.NO_DELETION_TIME || (ttl != Cell.NO_TTL && nowInSec < localDeletionTime);
        if (!live)
            return;
        if (!enforceStrictLiveness)
            rowLive = true;
        Selected selected = selected(column);
        if (selected == null)
            return;
        try
        {
            if (selected.complex == Complex.NONE)
                simpleCell(selected, timestamp, ttl, localDeletionTime, value);
            else
                complexCell(selected, path, value);
        }
        catch (IOException e)
        {
            throw new RuntimeException("Cannot read the value of " + column.name, e);
        }
    }

    /** The selected column of a cell, or null when the column is not selected; cells come in column order. */
    private Selected selected(ColumnMetadata column)
    {
        while (nextColumn < rowColumns.length)
        {
            Selected next = rowColumns[nextColumn];
            if (next.column == column)
                return next;
            int cmp = next.column.compareTo(column);
            if (cmp == 0)
                return next;
            if (cmp > 0)
                return null;
            nextColumn++;
            if (open != null)
                closeComplex();
        }
        return null;
    }

    private void simpleCell(Selected column, long timestamp, int ttl, long localDeletionTime, CellValueSource value) throws IOException
    {
        for (int output : column.writetimes)
        {
            writers[output].writeLong(row, timestamp);
            wrote(output, 8);
        }
        for (int output : column.ttls)
            writeTtl(output, ttl, localDeletionTime);
        if (column.values.length == 0)
            return;
        if (value == null || !value.hasValue())
        {
            for (int output : column.values)
            {
                writers[output].write(row, EMPTY, 0, 0);
                wrote(output, 0);
            }
            return;
        }
        if (column.direct())
        {
            int output = column.values[0];
            int length = stream(value, writers[output], row, column.column.type);
            wrote(output, length);
            return;
        }
        // a counter, or a column selected more than once: the value is read once, then written
        int length = stream(value, null, 0, column.column.type);
        if (column.counter)
        {
            long total = CounterContext.instance().total(staged(length), ByteBufferAccessor.instance);
            for (int output : column.values)
            {
                writers[output].writeLong(row, total);
                wrote(output, 8);
            }
            return;
        }
        for (int output : column.values)
        {
            writers[output].write(row, staging.staged, staging.start, length);
            wrote(output, length);
        }
    }

    private void writeTtl(int output, int ttl, long localDeletionTime)
    {
        long remaining = localDeletionTime - nowInSec;
        if (ttl == Cell.NO_TTL || remaining < 0)
        {
            writers[output].writeNull(row);
            wrote(output, -1);
            return;
        }
        writers[output].writeInt(row, (int) remaining);
        wrote(output, 4);
    }

    /**
     * Streams a cell value into a writer at an index, or into {@link #staging} for a null writer; returns
     * its length.  {@code columnType} is the type of the cell's column: the value comes with a length
     * vint when that type is of variable length.
     */
    private int stream(CellValueSource value, ArrowValueWriter into, int index, AbstractType<?> columnType) throws IOException
    {
        ValueTarget to = into == null ? staging : target;
        to.reset(into, index, columnType);
        value.streamValue(to);
        int length = to.finish();
        bytesSinceYield += length;
        return length;
    }

    /** A view of the staged value, for the counter total. */
    private ByteBuffer staged(int length)
    {
        if (stagedView.array() != staging.staged)
            stagedView = ByteBuffer.wrap(staging.staged);
        stagedView.limit(staging.start + length).position(staging.start);
        return stagedView;
    }

    /** One live cell of a non-frozen collection or UDT: an element, written into the column's child vectors. */
    private void complexCell(Selected column, CellPath path, CellValueSource value) throws IOException
    {
        if (!column.direct())
        {
            stageComplexCell(column, path, value);
            return;
        }
        int output = column.values[0];
        if (open != column)
        {
            if (open != null)
                closeComplex();
            open = column;
            column.count = 0;
            column.bytes = 0;
            mark(output);
            if (column.complex == Complex.UDT)
                ((ArrowValueWriter.StructWriter) writers[output]).startValue(row);
            else if (column.complex == Complex.MAP)
                column.first = ((ArrowValueWriter.MapWriter) writers[output]).startValue(row);
            else
                column.first = ((ArrowValueWriter.ListWriter) writers[output]).startValue(row);
        }
        int element = column.first + column.count;
        AbstractType<?> type = column.column.type;
        switch (column.complex)
        {
            case LIST:
                column.bytes += element(value, ((ArrowValueWriter.ListWriter) writers[output]).elements(), element, type);
                break;
            case SET:
            {
                ByteBuffer key = path.get(0);
                ((ArrowValueWriter.ListWriter) writers[output]).elements().write(element, key);
                column.bytes += key.remaining();
                break;
            }
            case MAP:
            {
                ArrowValueWriter.MapWriter map = (ArrowValueWriter.MapWriter) writers[output];
                ByteBuffer key = path.get(0);
                map.entry(element);
                map.keys().write(element, key);
                column.bytes += key.remaining() + element(value, map.values(), element, type);
                break;
            }
            case UDT:
            {
                // fields come in position order; a field with no cell is null
                ArrowValueWriter.StructWriter udt = (ArrowValueWriter.StructWriter) writers[output];
                ByteBuffer position = path.get(0);
                int field = position.getShort(position.position());
                for (; column.count < field; column.count++)
                    udt.field(column.count).writeNull(row);
                column.bytes += element(value, udt.field(field), row, type);
                break;
            }
            default:
                throw new AssertionError(column.complex);
        }
        column.count++;
    }

    /**
     * Writes one element value, empty when the cell has none; returns its length.  The value comes with
     * a length vint, as the column type (a multi-cell type, of variable length) has it.
     */
    private int element(CellValueSource value, ArrowValueWriter into, int index, AbstractType<?> columnType) throws IOException
    {
        if (value == null || !value.hasValue())
        {
            into.write(index, EMPTY, 0, 0);
            return 0;
        }
        return stream(value, into, index, columnType);
    }

    /** Ends the open non-frozen collection or UDT of the row. */
    private void closeComplex()
    {
        Selected column = open;
        open = null;
        int output = column.values[0];
        if (column.complex == Complex.UDT)
        {
            ArrowValueWriter.StructWriter udt = (ArrowValueWriter.StructWriter) writers[output];
            for (; column.count < udt.size(); column.count++)
                udt.field(column.count).writeNull(row);
        }
        else if (column.complex == Complex.MAP)
        {
            ((ArrowValueWriter.MapWriter) writers[output]).endValue(row, column.count);
        }
        else
        {
            ((ArrowValueWriter.ListWriter) writers[output]).endValue(row, column.count);
        }
        // as the frozen value counts it: the count, and each element's length and bytes
        rowBytes += 4 + 4 + column.bytes + 4L * column.count;
    }

    /**
     * A non-frozen collection or UDT selected more than once: its cells are gathered as the frozen
     * value, which is written to each output when the row ends.
     */
    private void stageComplexCell(Selected column, CellPath path, CellValueSource value) throws IOException
    {
        if (!column.present)
            startFrozen(column);
        ByteBuffer element = null;
        if (column.complex != Complex.SET)
        {
            int length = value == null || !value.hasValue() ? 0 : stream(value, null, 0, column.column.type);
            element = staged(length);
        }
        addFrozen(column, path, element);
        column.present = true;
    }

    /** Starts a frozen value, with room for the element count at its head. */
    private static void startFrozen(Selected column)
    {
        column.value = room(column.value, 4);
        column.offset = 0;
        column.length = 4;
        column.count = 0;
    }

    /** Adds one live cell of a non-frozen collection or UDT to its frozen value. */
    private static void addFrozen(Selected column, CellPath path, ByteBuffer value)
    {
        switch (column.complex)
        {
            case LIST:
                addElement(column, value);
                break;
            case SET:
                addElement(column, path.get(0));
                break;
            case MAP:
                addElement(column, path.get(0));
                addElement(column, value);
                break;
            case UDT:
                // fields by position, a missing one as null (length -1)
                int field = ByteBufferUtil.toShort(path.get(0));
                for (; column.count < field; column.count++)
                {
                    column.value = appendInt(column.value, column.length, -1);
                    column.length += 4;
                }
                addElement(column, value);
                break;
            default:
                throw new AssertionError(column.complex);
        }
        column.count++;
    }

    private static void addElement(Selected column, ByteBuffer element)
    {
        column.value = appendElement(column.value, column.length, element);
        column.length += 4 + element.remaining();
    }

    /** Ends a frozen value: a collection starts with its element count, a UDT with its first field. */
    private static void finishFrozen(Selected column)
    {
        if (column.count == 0)
            return;
        column.present = true;
        if (column.complex == Complex.UDT)
        {
            column.offset = 4;
            column.length -= 4;
        }
        else
        {
            column.value = appendInt(column.value, 0, column.count);
        }
    }

    private void mark(int output)
    {
        if (!written[output])
        {
            written[output] = true;
            writtenOutputs[writtenCount++] = output;
        }
    }

    private void wrote(int output, int length)
    {
        mark(output);
        rowBytes += length < 0 ? 1 : length + 4;
    }

    @Override
    public void endRow()
    {
        if (open != null)
            closeComplex();
        if (!rowLive)
        {
            rollback();
            return;
        }
        fill(false);
        rowsInPartition++;
        rowDone();
    }

    @Override
    public void abandonRow()
    {
        open = null;
        rollback();
    }

    /** Undoes the current row in every vector it was written to. */
    private void rollback()
    {
        for (int i = 0; i < writtenCount; i++)
        {
            int output = writtenOutputs[i];
            writers[output].rollback(row);
            written[output] = false;
        }
        writtenCount = 0;
        clearStaged();
    }

    /** Forgets the frozen values gathered from the row's cells. */
    private void clearStaged()
    {
        for (Selected column : stagedColumns)
            column.present = false;
    }

    @Override
    public void marker(RangeTombstoneMarker marker)
    {
    }

    @Override
    public void partitionEnd()
    {
        if (rowsInPartition == 0 && staticLive && staticOnlyPartitionsReturned)
        {
            batches.beforeRow();
            row = writer.rowCount();
            rowBytes = 0;
            fill(true);
            rowDone();
        }
        batches.partitionEnded(token, keyBytes, keyLength);
    }

    @Override
    public boolean yieldAfterPartition()
    {
        if (!batches.wantsYield() && bytesSinceYield < yieldBytes && nanoTime() - segmentStartNanos < yieldNanos)
            return false;
        bytesSinceYield = 0;
        segmentStartNanos = nanoTime();
        return true;
    }

    /** Writes the outputs the row's cells did not write: keys, token, static columns, and nulls. */
    private void fill(boolean staticOnly)
    {
        if (!staticOnly)
            for (Selected column : stagedColumns)
                if (column.present)
                    finishFrozen(column);
        for (int output = 0; output < sources.length; output++)
        {
            if (written[output])
                continue;
            ArrowValueWriter into = writers[output];
            switch (sources[output])
            {
                case TOKEN:
                    into.writeLong(row, token);
                    rowBytes += 12;
                    break;
                case PARTITION_KEY:
                {
                    int position = positions[output];
                    into.write(row, keyBytes, keyOffsets[position], keyLengths[position]);
                    rowBytes += keyLengths[position] + 4;
                    break;
                }
                case CLUSTERING:
                {
                    int length = staticOnly ? -1 : clusteringLengths[positions[output]];
                    if (length < 0)
                        into.writeNull(row);
                    else
                        into.write(row, clusteringBytes, clusteringOffsets[positions[output]], length);
                    rowBytes += length < 0 ? 1 : length + 4;
                    break;
                }
                default:
                    fillColumn(output, into);
            }
        }
        for (int i = 0; i < writtenCount; i++)
            written[writtenOutputs[i]] = false;
        writtenCount = 0;
    }

    /** A column output no cell of the row wrote: the static column's value, a gathered frozen value, or null. */
    private void fillColumn(int output, ArrowValueWriter into)
    {
        Selected column = columnOf[output];
        if (!column.present)
        {
            into.writeNull(row);
            rowBytes += 1;
            return;
        }
        switch (sources[output])
        {
            case WRITETIME:
                into.writeLong(row, column.timestamp);
                rowBytes += 12;
                break;
            case TTL:
                long remaining = column.localDeletionTime - nowInSec;
                if (column.ttl == Cell.NO_TTL || remaining < 0)
                {
                    into.writeNull(row);
                    rowBytes += 1;
                }
                else
                {
                    into.writeInt(row, (int) remaining);
                    rowBytes += 8;
                }
                break;
            default:
                if (column.counter)
                    into.writeLong(row, ByteArrayUtil.getLong(column.value, 0));
                else
                    into.write(row, column.value, column.offset, column.length);
                rowBytes += column.length + 4;
        }
    }

    /** The row is in every vector: count it, and send the batch when it is full. */
    private void rowDone()
    {
        clearStaged();
        if (++rowsSinceCancelCheck >= CANCEL_CHECK_ROWS)
        {
            rowsSinceCancelCheck = 0;
            if (batches.cancelled())
                throw new StreamCancelled();
        }
        writer.rowWritten();
        bytes += rowBytes;
        batches.rowWritten(bytes);
    }

    // ---- frozen values built from cells: a static non-frozen collection or UDT, or one selected twice

    private static byte[] room(byte[] to, int size)
    {
        return to.length >= size ? to : java.util.Arrays.copyOf(to, Math.max(size, to.length * 2));
    }

    private static byte[] appendInt(byte[] to, int at, int value)
    {
        to = room(to, at + 4);
        to[at] = (byte) (value >>> 24);
        to[at + 1] = (byte) (value >>> 16);
        to[at + 2] = (byte) (value >>> 8);
        to[at + 3] = (byte) value;
        return to;
    }

    private static byte[] append(byte[] to, int at, long value)
    {
        to = appendInt(to, at, (int) (value >>> 32));
        return appendInt(to, at + 4, (int) value);
    }

    private static byte[] append(byte[] to, int at, ByteBuffer value)
    {
        int length = value.remaining();
        to = room(to, at + length);
        ByteBufferUtil.copyBytes(value, value.position(), to, at, length);
        return to;
    }

    /** Appends {@code [int length][bytes]}. */
    private static byte[] appendElement(byte[] to, int at, ByteBuffer value)
    {
        to = appendInt(to, at, value.remaining());
        return append(to, at + 4, value);
    }

    /**
     * Where a cell value is streamed ({@link CellValueSource#streamValue}): straight into one output
     * vector at one index, or, with no writer, into a reused array.  The value comes as the replica
     * response carries it: the length vint first for a variable-length type, as its own call or at the
     * head of the bytes, then the bytes, read from the data file, copied from memory or given as an
     * array.
     */
    private static final class ValueTarget implements DataOutputPlus, SSTableCursorReader.DirectValueTarget
    {
        private ArrowValueWriter writer;
        private int index;
        private boolean variable;
        /** The value length, once known; -1 before the length vint of a variable-length value. */
        private int length;
        private boolean written;
        byte[] staged = new byte[64];
        int stagedLength;
        /** Where the value starts in {@link #staged}, after a length vint that came with the bytes. */
        int start;

        void reset(ArrowValueWriter writer, int index, AbstractType<?> type)
        {
            this.writer = writer;
            this.index = index;
            int fixed = type.valueLengthIfFixed();
            this.variable = fixed < 0;
            this.length = fixed;
            this.written = false;
            this.stagedLength = 0;
            this.start = 0;
        }

        /** Writes a value that did not come in one piece, and returns the value's length. */
        int finish()
        {
            if (written)
                return length;
            int valueLength = stagedLength;
            if (variable && length < 0 && stagedLength > 0)
            {
                start = VIntCoding.readLengthOfVInt(staged, ByteArrayAccessor.instance, 0);
                valueLength = VIntCoding.getUnsignedVInt32(staged, ByteArrayAccessor.instance, 0);
            }
            if (writer != null)
                writer.write(index, staged, start, valueLength);
            length = valueLength;
            return valueLength;
        }

        private void stage(int size)
        {
            if (staged.length < stagedLength + size)
                staged = java.util.Arrays.copyOf(staged, Math.max(stagedLength + size, staged.length * 2));
        }

        @Override
        public void writeUnsignedVInt32(int valueLength)
        {
            length = valueLength;
        }

        @Override
        public void readValue(DataInputPlus in, int valueLength) throws IOException
        {
            if (writer != null && stagedLength == 0)
            {
                writer.read(index, in, valueLength);
                length = valueLength;
                written = true;
                return;
            }
            stage(valueLength);
            in.readFully(staged, stagedLength, valueLength);
            stagedLength += valueLength;
        }

        @Override
        public void writeMemory(long address, int valueLength)
        {
            if (writer != null && stagedLength == 0)
            {
                writer.writeMemory(index, address, valueLength);
                length = valueLength;
                written = true;
                return;
            }
            stage(valueLength);
            MemoryUtil.getBytes(address, staged, stagedLength, valueLength);
            stagedLength += valueLength;
        }

        @Override
        public void write(byte[] bytes, int offset, int size)
        {
            if (writer != null && stagedLength == 0)
            {
                int skip = 0;
                int valueLength = length;
                if (variable && valueLength < 0 && size > 0)
                {
                    skip = VIntCoding.readLengthOfVInt(bytes, ByteArrayAccessor.instance, offset);
                    if (skip <= size)
                        valueLength = VIntCoding.getUnsignedVInt32(bytes, ByteArrayAccessor.instance, offset);
                }
                if (valueLength >= 0 && valueLength == size - skip)
                {
                    writer.write(index, bytes, offset + skip, valueLength);
                    length = valueLength;
                    written = true;
                    return;
                }
            }
            stage(size);
            System.arraycopy(bytes, offset, staged, stagedLength, size);
            stagedLength += size;
        }

        @Override
        public void write(int b)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void write(byte[] b)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void write(ByteBuffer buffer)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void writeByte(int v)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void writeLong(long v)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void writeUTF(String s)
        {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * The batch metadata, a UTF-8 JSON object: how many leading rows belong to complete partitions, and the
     * token and key of the last complete partition, left out when there is none ({@code named} false).
     */
    static byte[] batchMetadata(long completeRows, boolean named, long lastToken, byte[] lastKey, int lastKeyLength)
    {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(FlightSqlContract.COMPLETE_ROWS, Long.toString(completeRows));
        if (named)
        {
            metadata.put(FlightSqlContract.LAST_PARTITION_TOKEN, Long.toString(lastToken));
            metadata.put(FlightSqlContract.LAST_PARTITION_KEY, Base64.getEncoder().encodeToString(java.util.Arrays.copyOf(lastKey, lastKeyLength)));
        }
        return JsonUtils.writeAsJsonString(metadata).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
}
