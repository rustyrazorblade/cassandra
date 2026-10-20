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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;

import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.cql3.tree.Expression;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.LocalizeString.toUpperCaseLocalized;

/**
 * The node behind the Flight SQL calls: its schema, its permission checks with the caller's
 * {@link ClientState}, and its reads.
 *
 * <p>Statements on virtual tables (system_views.bulk_read_splits and the other system views) run as CQL
 * statements, the same way a CQL client reads them.  Virtual tables have no cursor read path.  Table
 * data is read on the cursor read path only, with no fallback ({@link BulkReadScan}).
 */
public class CassandraBackend implements BulkReadBackend
{
    private final BulkReadStage stage;

    public CassandraBackend(BulkReadStage stage)
    {
        this.stage = stage;
    }

    @Override
    public String serverName()
    {
        return "Apache Cassandra";
    }

    @Override
    public String serverVersion()
    {
        return FBUtilities.getReleaseVersionString();
    }

    @Override
    public String partitioner()
    {
        return DatabaseDescriptor.getPartitioner().getClass().getName();
    }

    @Override
    public int bulkReadSlots()
    {
        return stage.threads;
    }

    @Override
    public List<String> features()
    {
        return List.of(FlightSqlContract.FEATURE_PREPARED_STATEMENTS);
    }

    @Override
    public List<String> keyspaces()
    {
        List<String> names = new ArrayList<>(org.apache.cassandra.schema.Schema.instance.getKeyspaces());
        for (KeyspaceMetadata virtual : VirtualKeyspaceRegistry.instance.virtualKeyspacesMetadata())
            names.add(virtual.name);
        names.sort(Comparator.naturalOrder());
        return names;
    }

    @Override
    public Iterable<TableMetadata> tables(String keyspace)
    {
        KeyspaceMetadata metadata = org.apache.cassandra.schema.Schema.instance.getKeyspaceMetadata(keyspace);
        if (metadata == null)
            return List.of();
        Map<String, TableMetadata> byName = new TreeMap<>();
        metadata.tablesAndViews().forEach(t -> byName.put(t.name, t));
        return byName.values();
    }

    @Override
    public TableMetadata table(String keyspace, String table)
    {
        return org.apache.cassandra.schema.Schema.instance.getTableMetadata(keyspace, table);
    }

    private static ClientState clientState(FlightRequest request)
    {
        return (ClientState) request.principal;
    }

    @Override
    public void authorize(FlightRequest request, BulkReadStatement statement)
    {
        ClientState state = clientState(request);
        try
        {
            state.ensureTablePermission(statement.table, Permission.SELECT);
            if (usesMaskedColumn(statement) && !state.hasTablePermission(statement.table, Permission.UNMASK))
                throw new UnauthorizedException("User " + state.getUser().getName() + " has no UNMASK permission on "
                                                + statement.table + ", which a bulk read of its masked columns needs");
        }
        catch (UnauthorizedException e)
        {
            throw new BulkReadException(FlightErrorReason.UNAUTHORIZED, e.getMessage());
        }
        catch (InvalidRequestException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
        catch (RequestExecutionException e)
        {
            throw new BulkReadException(FlightErrorReason.REPLICA_UNAVAILABLE, "Cannot check permissions now: " + e.getMessage());
        }
    }

    private static boolean usesMaskedColumn(BulkReadStatement statement)
    {
        for (BulkReadStatement.Output o : statement.outputs)
            if (o.column != null && o.column.isMasked())
                return true;
        for (ColumnMetadata column : statement.table.columns())
            if (column.isMasked() && statement.filters.stream().anyMatch(f -> references(f, column)))
                return true;
        return false;
    }

    private static boolean references(org.apache.cassandra.cql3.tree.Expression filter, ColumnMetadata column)
    {
        org.apache.cassandra.cql3.tree.Expression left = filter instanceof org.apache.cassandra.cql3.tree.Expression.Comparison
                                                        ? ((org.apache.cassandra.cql3.tree.Expression.Comparison) filter).left
                                                        : filter instanceof org.apache.cassandra.cql3.tree.Expression.InExpr
                                                          ? ((org.apache.cassandra.cql3.tree.Expression.InExpr) filter).left
                                                          : filter instanceof org.apache.cassandra.cql3.tree.Expression.ContainsExpr
                                                            ? ((org.apache.cassandra.cql3.tree.Expression.ContainsExpr) filter).collection
                                                            : null;
        if (left instanceof org.apache.cassandra.cql3.tree.Expression.ElementAccess)
            left = ((org.apache.cassandra.cql3.tree.Expression.ElementAccess) left).base;
        return left instanceof org.apache.cassandra.cql3.tree.Expression.ColumnRef
               && ((org.apache.cassandra.cql3.tree.Expression.ColumnRef) left).name.getName().equals(column.name.toString());
    }

    @Override
    public void checkReplicas(BulkReadStatement statement, long rangeStart, long rangeEnd, long planEpoch)
    {
        KeyspaceMetadata keyspace = org.apache.cassandra.schema.Schema.instance.getKeyspaceMetadata(statement.table.keyspace);
        boolean changed;
        try
        {
            changed = keyspace == null || BulkReadSplits.replicasChanged(keyspace, rangeStart, rangeEnd, planEpoch);
        }
        catch (RuntimeException e)
        {
            throw new BulkReadException(FlightErrorReason.REPLICA_UNAVAILABLE, "Cannot read cluster metadata at epoch " + planEpoch + ": " + e.getMessage());
        }
        if (changed)
            throw new BulkReadException(FlightErrorReason.STALE_REPLICAS, "The replicas of (" + rangeStart + ", " + rangeEnd + "] changed after epoch "
                                                                          + planEpoch + "; read bulk_read_splits for this range again");
    }

    /** The operators of the WHERE filters this node serves. */
    static final List<String> PUSHED_FILTER_OPERATORS = List.of("=", "<", "<=", ">", ">=", "IN");

    @Override
    public List<String> pushedFilterOperators()
    {
        return PUSHED_FILTER_OPERATORS;
    }

    /** The clock of the bulk reads, in seconds; a test fixes it to compare with a CQL read at the same time. */
    @VisibleForTesting
    static volatile LongSupplier nowInSec = FBUtilities::nowInSeconds;

    /** The CQL statement of a bulk read statement, for the table version it was prepared on. */
    private static final class CqlRead
    {
        final TableMetadata table;
        final SelectStatement select;

        CqlRead(TableMetadata table, SelectStatement select)
        {
            this.table = table;
            this.select = select;
        }
    }

    private final Cache<String, CqlRead> cqlReads = Caffeine.newBuilder()
                                                            .maximumSize(10_000)
                                                            .expireAfterAccess(1, TimeUnit.HOURS)
                                                            .build();

    @Override
    public void validate(BulkReadStatement statement)
    {
        cqlRead(statement);
    }

    /**
     * The CQL SELECT the bulk read statement runs as, with ALLOW FILTERING: the same statement text, so
     * the bind markers are in the same order.  The filters, limits and column selection of the read come
     * from it, as for a CQL read of the same statement.
     */
    static SelectStatement cqlSelect(BulkReadStatement statement)
    {
        checkServed(statement);
        String cql = statement.sql.trim();
        while (cql.endsWith(";"))
            cql = cql.substring(0, cql.length() - 1).trim();
        if (!toUpperCaseLocalized(cql).replaceAll("\\s+", " ").endsWith("ALLOW FILTERING"))
            cql = cql + " ALLOW FILTERING";
        CQLStatement prepared;
        try
        {
            ClientState state = ClientState.forInternalCalls();
            prepared = QueryProcessor.parseStatement(cql).prepare(state);
            prepared.validate(state);
        }
        catch (SyntaxException | InvalidRequestException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
        if (!(prepared instanceof SelectStatement))
            throw BulkReadException.unsupported("Only SELECT is supported");
        return (SelectStatement) prepared;
    }

    private SelectStatement cqlRead(BulkReadStatement statement)
    {
        CqlRead cached = cqlReads.getIfPresent(statement.sql);
        if (cached != null && cached.table == statement.table)
            return cached.select;
        SelectStatement select = cqlSelect(statement);
        cqlReads.put(statement.sql, new CqlRead(statement.table, select));
        return select;
    }

    /** Rejects what the v1 rules allow but this node does not serve yet. */
    private static void checkServed(BulkReadStatement statement)
    {
        if (statement.isAggregate())
            throw BulkReadException.unsupported("Partial aggregates are not supported on this node yet");
        for (BulkReadStatement.Output o : statement.outputs)
            if ((o.kind == BulkReadStatement.OutputKind.WRITETIME || o.kind == BulkReadStatement.OutputKind.TTL) && o.column.type.isMultiCell())
                throw BulkReadException.unsupported("WRITETIME and TTL of a non-frozen collection or UDT are not supported on this node yet: " + o.name);
        for (Expression filter : statement.filters)
        {
            if (filter instanceof Expression.ContainsExpr)
                throw BulkReadException.unsupported("CONTAINS and CONTAINS KEY filters are not supported on this node yet");
            if (filter instanceof Expression.Comparison && ((Expression.Comparison) filter).left instanceof Expression.ElementAccess)
                throw BulkReadException.unsupported("Map element filters are not supported on this node yet");
            for (ColumnMetadata column : statement.table.columns())
                if (column.type.isCounter() && references(filter, column))
                    throw BulkReadException.unsupported("Filters on counter columns are not supported on this node yet");
        }
    }

    @Override
    public void read(FlightRequest request, BulkReadStatement statement, List<ByteBuffer> values, BulkReadHandle.Ticket ticket,
                     BufferAllocator allocator, ServerStreamListener listener)
    {
        SelectStatement select = cqlRead(statement);
        BulkReadScan scan = BulkReadScan.open(statement, select, values, ticket.startAfterPartitionKey, nowInSec.getAsLong(), listener);
        stage.submit(() -> scan.run(allocator));
    }

    // ----- virtual tables -----

    private static final class CqlVirtualStatement implements VirtualStatement
    {
        final SelectStatement statement;
        final Schema resultSchema;
        final Schema parameterSchema;
        final List<AbstractType<?>> parameterTypes;
        final List<AbstractType<?>> resultTypes;

        CqlVirtualStatement(SelectStatement statement, TableMetadata table)
        {
            this.statement = statement;
            List<Field> fields = new ArrayList<>();
            resultTypes = new ArrayList<>();
            for (ColumnSpecification spec : statement.getResultMetadata().names)
            {
                ColumnMetadata column = table.getColumn(spec.name);
                fields.add(column != null ? ArrowTypeMapping.columnField(table, column, spec.name.toString())
                                          : ArrowTypeMapping.field(spec.name.toString(), spec.type, true,
                                                                   Map.of(FlightSqlContract.TYPE_NAME, ArrowTypeMapping.cqlTypeName(spec.type))));
                resultTypes.add(spec.type);
            }
            resultSchema = new Schema(fields);
            List<Field> parameters = new ArrayList<>();
            parameterTypes = new ArrayList<>();
            for (ColumnSpecification spec : statement.getBindVariables())
            {
                AbstractType<?> type = spec.type.isMultiCell() ? spec.type.freeze() : spec.type;
                parameters.add(ArrowTypeMapping.field(spec.name.toString(), type, true,
                                                      Map.of(FlightSqlContract.TYPE_NAME, ArrowTypeMapping.cqlTypeName(type))));
                parameterTypes.add(type);
            }
            parameterSchema = new Schema(parameters);
        }

        @Override public Schema resultSchema() { return resultSchema; }
        @Override public Schema parameterSchema() { return parameterSchema; }
        @Override public List<AbstractType<?>> parameterTypes() { return parameterTypes; }
    }

    @Override
    public VirtualStatement prepareVirtual(FlightRequest request, String sql, TableMetadata table)
    {
        ClientState state = clientState(request);
        try
        {
            CQLStatement prepared = QueryProcessor.parseStatement(sql).prepare(state);
            if (!(prepared instanceof SelectStatement))
                throw BulkReadException.unsupported("Only SELECT is supported");
            prepared.authorize(state);
            prepared.validate(state);
            return new CqlVirtualStatement((SelectStatement) prepared, table);
        }
        catch (SyntaxException | InvalidRequestException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
        catch (UnauthorizedException e)
        {
            throw new BulkReadException(FlightErrorReason.UNAUTHORIZED, e.getMessage());
        }
        catch (UnsupportedArrowTypeException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
    }

    @Override
    public void readVirtual(FlightRequest request, VirtualStatement virtual, List<ByteBuffer> values, BufferAllocator allocator,
                            ServerStreamListener listener)
    {
        CqlVirtualStatement statement = (CqlVirtualStatement) virtual;
        ClientState state = clientState(request);
        ResultSet result;
        try
        {
            statement.statement.authorize(state);
            QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.LOCAL_ONE, values);
            ResultMessage.Rows rows = statement.statement.execute(new QueryState(state), options, Dispatcher.RequestTime.forImmediateExecution());
            result = rows.result;
        }
        catch (UnauthorizedException e)
        {
            throw new BulkReadException(FlightErrorReason.UNAUTHORIZED, e.getMessage());
        }
        catch (InvalidRequestException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
        try (VectorSchemaRoot root = VectorSchemaRoot.create(statement.resultSchema, allocator))
        {
            root.allocateNew();
            listener.start(root);
            ArrowRowWriter writer = new ArrowRowWriter(root, statement.resultTypes);
            List<ByteBuffer> row = new ArrayList<>(statement.resultTypes.size());
            for (List<byte[]> values1 : result.rows)
            {
                row.clear();
                for (byte[] v : values1)
                    row.add(v == null ? null : ByteBuffer.wrap(v));
                writer.writeRow(row);
                if (writer.rowCount() == BulkReadFlightSqlProducer.CATALOG_BATCH_ROWS)
                {
                    writer.finish();
                    listener.putNext();
                    writer.reset();
                }
            }
            if (writer.rowCount() > 0 || result.rows.isEmpty())
            {
                writer.finish();
                listener.putNext();
            }
        }
        listener.completed();
    }
}
