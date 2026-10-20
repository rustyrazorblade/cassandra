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
package org.apache.cassandra.flight.mock;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.tree.Expression;
import org.apache.cassandra.cql3.tree.SelectAst;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.flight.ArrowRowWriter;
import org.apache.cassandra.flight.ArrowTypeMapping;
import org.apache.cassandra.flight.BulkReadBackend;
import org.apache.cassandra.flight.BulkReadException;
import org.apache.cassandra.flight.BulkReadFlightSqlProducer;
import org.apache.cassandra.flight.BulkReadHandle;
import org.apache.cassandra.flight.BulkReadStatement;
import org.apache.cassandra.flight.FlightErrorReason;
import org.apache.cassandra.flight.FlightRequest;
import org.apache.cassandra.flight.FlightSqlContract;
import org.apache.cassandra.flight.fixtures.FixtureCase;
import org.apache.cassandra.flight.fixtures.Fixtures;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.JsonUtils;

/**
 * Serves the golden fixtures as tables of keyspace {@code fixtures}.  Each fixture table is split into
 * {@code splits} equal token ranges; a split returns the fixture rows whose partition token is in its
 * range, so reading every split returns every row exactly once.  Filters are not applied: the mock is for
 * client development, and the fixture rows are few.
 */
public class MockBackend implements BulkReadBackend
{
    public static final String DATACENTER = "dc1";

    private final Map<String, Fixtures.Built> fixtures = new TreeMap<>();
    private final Map<String, TableMetadata> virtualTables = new LinkedHashMap<>();
    private final int splits;
    private final List<String> replicas;
    private final int batchRows;
    private volatile long epoch = 1;

    public MockBackend(int splits, List<String> replicas, int batchRows)
    {
        this.splits = splits;
        this.replicas = replicas;
        this.batchRows = batchRows;
        for (Fixtures.Built built : Fixtures.buildAll())
            fixtures.put(built.source.name, built);
        TableMetadata splitsTable = MockSystemViews.bulkReadSplits();
        TableMetadata rangesTable = MockSystemViews.rangeReplicas();
        virtualTables.put(splitsTable.name, splitsTable);
        virtualTables.put(rangesTable.name, rangesTable);
    }

    /** Moves the plan epoch on; a split planned before it gets stale_replicas when its range is in {@code staleSplit}. */
    public void advanceEpoch()
    {
        epoch++;
    }

    public long epoch()
    {
        return epoch;
    }

    @Override public String serverName() { return "Apache Cassandra (bulk read mock)"; }
    @Override public String serverVersion() { return "6.0-mock"; }
    @Override public String partitioner() { return "org.apache.cassandra.dht.Murmur3Partitioner"; }
    @Override public int bulkReadSlots() { return 4; }

    @Override
    public List<String> features()
    {
        return List.of(FlightSqlContract.FEATURE_PREPARED_STATEMENTS, FlightSqlContract.FEATURE_PARTIAL_AGGREGATES);
    }

    @Override
    public List<String> keyspaces()
    {
        return List.of(FixtureCase.KEYSPACE, MockSystemViews.KEYSPACE);
    }

    @Override
    public Iterable<TableMetadata> tables(String keyspace)
    {
        List<TableMetadata> tables = new ArrayList<>();
        if (keyspace.equals(FixtureCase.KEYSPACE))
            fixtures.values().forEach(f -> tables.add(f.table));
        else if (keyspace.equals(MockSystemViews.KEYSPACE))
            tables.addAll(virtualTables.values());
        return tables;
    }

    @Override
    public TableMetadata table(String keyspace, String table)
    {
        if (keyspace.equals(FixtureCase.KEYSPACE))
        {
            Fixtures.Built built = fixtures.get(table);
            return built == null ? null : built.table;
        }
        return keyspace.equals(MockSystemViews.KEYSPACE) ? virtualTables.get(table) : null;
    }

    @Override
    public void authorize(FlightRequest request, BulkReadStatement statement)
    {
    }

    @Override
    public void checkReplicas(BulkReadStatement statement, long rangeStart, long rangeEnd, long planEpoch)
    {
        if (planEpoch < epoch)
            throw new BulkReadException(FlightErrorReason.STALE_REPLICAS, "The replicas of (" + rangeStart + ", " + rangeEnd
                                                                          + "] changed since epoch " + planEpoch);
    }

    /** The token ranges of the splits: (start, end], covering the ring. */
    public List<long[]> splitRanges()
    {
        List<long[]> ranges = new ArrayList<>(splits);
        java.math.BigInteger min = java.math.BigInteger.valueOf(Long.MIN_VALUE);
        java.math.BigInteger width = java.math.BigInteger.valueOf(Long.MAX_VALUE).subtract(min);
        long start = Long.MIN_VALUE;
        for (int i = 1; i <= splits; i++)
        {
            long end = i == splits ? Long.MAX_VALUE
                                   : min.add(width.multiply(java.math.BigInteger.valueOf(i)).divide(java.math.BigInteger.valueOf(splits))).longValue();
            ranges.add(new long[]{ start, end });
            start = end;
        }
        return ranges;
    }

    @Override
    public void read(FlightRequest request, BulkReadStatement statement, List<ByteBuffer> values, BulkReadHandle.Ticket ticket,
                     BufferAllocator allocator, ServerStreamListener listener)
    {
        Fixtures.Built built = fixtures.get(statement.table.name);
        long start = BulkReadFlightSqlProducer.rangeValue(statement.rangeStart, ticket.handle);
        long end = BulkReadFlightSqlProducer.rangeValue(statement.rangeEnd, ticket.handle);
        int[] columns = fixtureColumns(built, statement);
        int limit = limit(statement.limit, values);
        String inject = request.header(MockFlightSqlServer.INJECT_HEADER);
        long delay = request.header(MockFlightSqlServer.DELAY_HEADER) == null ? 1000 : Long.parseLong(request.header(MockFlightSqlServer.DELAY_HEADER));

        List<List<ByteBuffer>> rows = new ArrayList<>();
        List<Integer> sources = new ArrayList<>();
        if (built.isAggregate())
        {
            // The partial states of the whole fixture come from the split holding token 0; other splits send
            // what an empty split sends: one row without GROUP BY, no rows with it.
            boolean holder = start < 0 && 0 <= end;
            for (int i = 0; i < built.rows.size(); i++)
                if (holder)
                {
                    rows.add(project(built.rows.get(i), columns));
                    sources.add(i);
                }
            if (!holder && statement.groupBy.isEmpty())
            {
                List<ByteBuffer> empty = new ArrayList<>();
                for (BulkReadStatement.Output o : statement.outputs)
                    empty.add(o.state == ArrowTypeMapping.PartialState.COUNT || o.state == ArrowTypeMapping.PartialState.AVG_COUNT
                              ? LongType.instance.decompose(0L) : null);
                rows.add(empty);
                sources.add(-1);
            }
        }
        else
        {
            for (int i = 0; i < built.rows.size(); i++)
            {
                long token = built.tokens.get(i);
                if (token <= start || token > end)
                    continue;
                if (ticket.startAfterPartitionKey != null && !after(built, i, ticket.startAfterPartitionKey))
                    continue;
                if (rows.size() == limit)
                    break;
                rows.add(project(built.rows.get(i), columns));
                sources.add(i);
            }
        }

        // Close the vectors before the end of the stream, as the node does.
        FlightRuntimeException failure = null;
        try (VectorSchemaRoot root = VectorSchemaRoot.create(statement.resultSchema(), allocator))
        {
            listener.start(root);
            List<AbstractType<?>> types = writerTypes(built, columns);
            int sent = 0;
            int batches = 0;
            do
            {
                if (listener.isCancelled())
                    return;
                if (batches == 1 && MockFlightSqlServer.FAIL_MID_STREAM.equals(inject))
                {
                    failure = FlightErrorReason.READ_FAILURE.toException("Injected failure in the middle of the stream");
                    break;
                }
                if (batches > 0 && MockFlightSqlServer.SLOW_STREAM.equals(inject))
                    TimeUnit.MILLISECONDS.sleep(delay);
                root.allocateNew();
                ArrowRowWriter writer = new ArrowRowWriter(root, types);
                int from = sent;
                for (int i = 0; i < batchRows && sent < rows.size(); i++, sent++)
                    writer.writeRow(rows.get(sent));
                writer.finish();
                if (!built.isAggregate())
                {
                    int complete = completeRows(built, sources, from, sent);
                    Integer last = complete == 0 ? null : sources.get(from + complete - 1);
                    byte[] metadata = batchMetadata(complete, last == null ? null : built.tokens.get(last),
                                                    last == null ? null : built.partitionKeys.get(last));
                    // putNext takes ownership of the metadata buffer.
                    ArrowBuf buf = allocator.buffer(metadata.length);
                    buf.writeBytes(metadata);
                    listener.putNext(buf);
                }
                else
                {
                    listener.putNext();
                }
                batches++;
            }
            while (sent < rows.size());
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            failure = FlightErrorReason.READ_FAILURE.toException("Interrupted");
        }
        if (failure != null)
            listener.error(failure);
        else
            listener.completed();
    }

    /**
     * How many leading rows of the batch [from, to) belong to complete partitions: all of them when the batch
     * ends the stream or ends on a partition boundary, else the rows before the partition that continues.
     */
    static int completeRows(Fixtures.Built built, List<Integer> sources, int from, int to)
    {
        if (to == sources.size() || to == from)
            return to - from;
        ByteBuffer open = built.partitionKeys.get(sources.get(to - 1));
        if (!built.partitionKeys.get(sources.get(to)).equals(open))
            return to - from;
        int first = to - 1;
        while (first > from && built.partitionKeys.get(sources.get(first - 1)).equals(open))
            first--;
        return first - from;
    }

    /**
     * The batch metadata, a UTF-8 JSON object: how many leading rows belong to complete partitions, and the
     * token and key of the last complete partition, left out when no partition ended in the batch.
     */
    public static byte[] batchMetadata(int completeRows, Long token, ByteBuffer key)
    {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(FlightSqlContract.COMPLETE_ROWS, Integer.toString(completeRows));
        if (token != null)
        {
            metadata.put(FlightSqlContract.LAST_PARTITION_TOKEN, Long.toString(token));
            metadata.put(FlightSqlContract.LAST_PARTITION_KEY, Base64.getEncoder().encodeToString(org.apache.cassandra.utils.ByteBufferUtil.getArray(key)));
        }
        return JsonUtils.writeAsJsonString(metadata).getBytes(StandardCharsets.UTF_8);
    }

    private static boolean after(Fixtures.Built built, int row, ByteBuffer startAfter)
    {
        long token = built.tokens.get(row);
        long afterToken = org.apache.cassandra.dht.Murmur3Partitioner.instance.getToken(startAfter).getLongValue();
        if (token != afterToken)
            return token > afterToken;
        return built.partitionKeys.get(row).compareTo(startAfter) > 0;
    }

    private static int limit(Expression limit, List<ByteBuffer> values)
    {
        if (limit == null)
            return Integer.MAX_VALUE;
        if (limit instanceof Expression.BindMarker)
            return Int32Type.instance.compose(values.get(((Expression.BindMarker) limit).ordinal));
        return ((Number) ((Expression.Literal) limit).value).intValue();
    }

    private static List<ByteBuffer> project(List<ByteBuffer> row, int[] columns)
    {
        List<ByteBuffer> out = new ArrayList<>(columns.length);
        for (int c : columns)
            out.add(row.get(c));
        return out;
    }

    private static List<AbstractType<?>> writerTypes(Fixtures.Built built, int[] columns)
    {
        List<AbstractType<?>> types = new ArrayList<>(columns.length);
        for (int c : columns)
            types.add(built.writerTypes.get(c));
        return types;
    }

    /** For each output of the statement, the fixture column with the same kind and column. */
    private static int[] fixtureColumns(Fixtures.Built built, BulkReadStatement statement)
    {
        int[] columns = new int[statement.outputs.size()];
        for (int i = 0; i < columns.length; i++)
        {
            BulkReadStatement.Output o = statement.outputs.get(i);
            columns[i] = -1;
            for (int j = 0; j < built.source.outputs.size() && columns[i] < 0; j++)
            {
                FixtureCase.Output f = built.source.outputs.get(j);
                String column = o.column == null ? null : o.column.name.toString();
                boolean sameColumn = column == null ? f.column == null || f.kind == FixtureCase.OutputKind.TOKEN : column.equals(f.column);
                boolean match;
                switch (o.kind)
                {
                    case COLUMN: match = f.kind == FixtureCase.OutputKind.COLUMN && sameColumn; break;
                    case TOKEN: match = f.kind == FixtureCase.OutputKind.TOKEN; break;
                    case WRITETIME: match = f.kind == FixtureCase.OutputKind.WRITETIME && sameColumn; break;
                    case TTL: match = f.kind == FixtureCase.OutputKind.TTL && sameColumn; break;
                    default: match = f.kind == FixtureCase.OutputKind.PARTIAL && f.state == o.state && sameColumn; break;
                }
                if (match)
                    columns[i] = j;
            }
            if (columns[i] < 0)
                throw BulkReadException.unsupported("The mock has no fixture data for " + o.name + " of " + statement.table.name
                                                    + "; see " + built.source.name + ".cql for what it holds");
        }
        return columns;
    }

    // ----- virtual tables -----

    private static final class MockVirtualStatement implements VirtualStatement
    {
        final TableMetadata table;
        final List<ColumnMetadata> selected;
        final Map<String, Expression> restrictions;
        final Schema resultSchema;
        final Schema parameterSchema;
        final List<AbstractType<?>> parameterTypes;

        MockVirtualStatement(TableMetadata table, List<ColumnMetadata> selected, Map<String, Expression> restrictions,
                             List<AbstractType<?>> parameterTypes, List<Field> parameterFields)
        {
            this.table = table;
            this.selected = selected;
            this.restrictions = restrictions;
            this.parameterTypes = parameterTypes;
            List<Field> fields = new ArrayList<>();
            for (ColumnMetadata c : selected)
                fields.add(ArrowTypeMapping.columnField(table, c, c.name.toString()));
            this.resultSchema = new Schema(fields);
            this.parameterSchema = new Schema(parameterFields);
        }

        @Override public Schema resultSchema() { return resultSchema; }
        @Override public Schema parameterSchema() { return parameterSchema; }
        @Override public List<AbstractType<?>> parameterTypes() { return parameterTypes; }
    }

    @Override
    public VirtualStatement prepareVirtual(FlightRequest request, String sql, TableMetadata table)
    {
        SelectAst ast = BulkReadStatement.parse(sql);
        List<ColumnMetadata> selected = new ArrayList<>();
        if (ast.selectItems.isEmpty())
        {
            Iterator<ColumnMetadata> it = table.allColumnsInSelectOrder();
            while (it.hasNext())
                selected.add(it.next());
        }
        else
        {
            for (SelectAst.SelectItemAst item : ast.selectItems)
                selected.add(column(table, item.expression));
        }
        Map<String, Expression> restrictions = new LinkedHashMap<>();
        TreeMap<Integer, AbstractType<?>> types = new TreeMap<>();
        TreeMap<Integer, Field> fields = new TreeMap<>();
        if (ast.where != null)
        {
            for (Expression p : ast.where.predicates)
            {
                if (!(p instanceof Expression.Comparison) || ((Expression.Comparison) p).operator != Expression.Comparison.Operator.EQ)
                    throw BulkReadException.unsupported("The mock takes only = restrictions on " + table.name);
                Expression.Comparison c = (Expression.Comparison) p;
                ColumnMetadata column = column(table, c.left);
                restrictions.put(column.name.toString(), c.right);
                if (c.right instanceof Expression.BindMarker)
                {
                    int ordinal = ((Expression.BindMarker) c.right).ordinal;
                    types.put(ordinal, column.type);
                    fields.put(ordinal, ArrowTypeMapping.field(column.name.toString(), column.type, true, Map.of()));
                }
            }
        }
        return new MockVirtualStatement(table, selected, restrictions, new ArrayList<>(types.values()), new ArrayList<>(fields.values()));
    }

    private static ColumnMetadata column(TableMetadata table, Expression e)
    {
        if (!(e instanceof Expression.ColumnRef))
            throw BulkReadException.unsupported("Expected a column");
        ColumnMetadata column = table.getColumn(ColumnIdentifier.getInterned(((Expression.ColumnRef) e).name.getName(), true));
        if (column == null)
            throw BulkReadException.unsupported("Undefined column " + ((Expression.ColumnRef) e).name.getName());
        return column;
    }

    private static String text(Expression e, List<ByteBuffer> values)
    {
        if (e == null)
            return null;
        if (e instanceof Expression.BindMarker)
        {
            ByteBuffer v = values.get(((Expression.BindMarker) e).ordinal);
            return v == null ? null : UTF8Type.instance.compose(v);
        }
        return String.valueOf(((Expression.Literal) e).value);
    }

    @Override
    public void readVirtual(FlightRequest request, VirtualStatement virtual, List<ByteBuffer> values, BufferAllocator allocator,
                            ServerStreamListener listener)
    {
        MockVirtualStatement statement = (MockVirtualStatement) virtual;
        List<Map<String, ByteBuffer>> rows = new ArrayList<>();
        String datacenter = text(statement.restrictions.get("datacenter"), values);
        List<String> rowReplicas = datacenter == null || datacenter.equals(DATACENTER) ? replicas : List.of();
        ByteBuffer replicaList = ListType.getInstance(UTF8Type.instance, false).decompose(rowReplicas);
        if (statement.table.name.equals("bulk_read_splits"))
        {
            String keyspace = text(statement.restrictions.get("keyspace_name"), values);
            String table = text(statement.restrictions.get("table_name"), values);
            if (keyspace == null || table == null)
                throw BulkReadException.unsupported("bulk_read_splits needs keyspace_name = ? AND table_name = ?");
            Fixtures.Built built = FixtureCase.KEYSPACE.equals(keyspace) ? fixtures.get(table) : null;
            if (built != null)
            {
                List<long[]> ranges = splitRanges();
                for (int i = 0; i < ranges.size(); i++)
                {
                    long[] range = ranges.get(i);
                    long count = built.tokens.stream().filter(t -> t > range[0] && t <= range[1]).count();
                    Map<String, ByteBuffer> row = new LinkedHashMap<>();
                    row.put("keyspace_name", UTF8Type.instance.decompose(keyspace));
                    row.put("table_name", UTF8Type.instance.decompose(table));
                    row.put("split_id", Int32Type.instance.decompose(i));
                    row.put("range_start", LongType.instance.decompose(range[0]));
                    row.put("range_end", LongType.instance.decompose(range[1]));
                    row.put("replicas", replicaList);
                    row.put("estimated_bytes", LongType.instance.decompose(count * 100));
                    row.put("estimated_rows", LongType.instance.decompose(count));
                    row.put("epoch", LongType.instance.decompose(epoch));
                    row.put("target_split_bytes", statement.restrictions.containsKey("target_split_bytes")
                                                  ? LongType.instance.decompose(Long.parseLong(text(statement.restrictions.get("target_split_bytes"), values)))
                                                  : null);
                    row.put("datacenter", datacenter == null ? null : UTF8Type.instance.decompose(datacenter));
                    rows.add(row);
                }
            }
        }
        else
        {
            for (String keyspace : keyspaces())
            {
                String wanted = text(statement.restrictions.get("keyspace_name"), values);
                if (wanted != null && !wanted.equals(keyspace))
                    continue;
                for (long[] range : splitRanges())
                {
                    Map<String, ByteBuffer> row = new LinkedHashMap<>();
                    row.put("keyspace_name", UTF8Type.instance.decompose(keyspace));
                    row.put("range_start", LongType.instance.decompose(range[0]));
                    row.put("range_end", LongType.instance.decompose(range[1]));
                    row.put("replicas", replicaList);
                    row.put("epoch", LongType.instance.decompose(epoch));
                    rows.add(row);
                }
            }
        }

        List<AbstractType<?>> types = new ArrayList<>();
        for (ColumnMetadata c : statement.selected)
            types.add(c.type);
        try (VectorSchemaRoot root = VectorSchemaRoot.create(statement.resultSchema, allocator))
        {
            root.allocateNew();
            ArrowRowWriter writer = new ArrowRowWriter(root, types);
            for (Map<String, ByteBuffer> row : rows)
            {
                ByteBuffer[] out = new ByteBuffer[statement.selected.size()];
                for (int i = 0; i < out.length; i++)
                    out[i] = row.get(statement.selected.get(i).name.toString());
                writer.writeRow(Arrays.asList(out));
            }
            writer.finish();
            listener.start(root);
            listener.putNext();
        }
        listener.completed();
    }
}
