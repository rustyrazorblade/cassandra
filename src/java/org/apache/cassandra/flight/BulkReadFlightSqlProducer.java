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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;

import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SchemaResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.FlightSqlProducer;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionClosePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementResult;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCatalogs;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCrossReference;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetDbSchemas;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetExportedKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetImportedKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetPrimaryKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetSqlInfo;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTableTypes;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTables;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetXdbcTypeInfo;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementUpdate;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementUpdate;
import org.apache.arrow.flight.sql.impl.FlightSql.DoPutPreparedStatementResult;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.tree.Expression;
import org.apache.cassandra.cql3.tree.SelectAst;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The Flight SQL calls of the bulk read contract: GetSqlInfo, the catalog calls, prepared statements,
 * GetFlightInfo and DoGet.  The node, or the mock server, plugs in through {@link BulkReadBackend}.
 * Every error carries a contract reason; see {@link FlightErrorReason}.  Each stream closes its vectors
 * before it ends: the client may stop the server and close its allocator as soon as it sees the end.
 */
public class BulkReadFlightSqlProducer implements FlightSqlProducer
{
    private static final Logger logger = LoggerFactory.getLogger(BulkReadFlightSqlProducer.class);

    /** Rows per batch of the catalog results. */
    static final int CATALOG_BATCH_ROWS = 4096;

    protected final BufferAllocator allocator;
    protected final BulkReadBackend backend;
    // Parsed statements by text; a statement is analyzed again when its table changes.
    private final Cache<String, BulkReadStatement> statements = Caffeine.newBuilder()
                                                                        .maximumSize(10_000)
                                                                        .expireAfterAccess(1, TimeUnit.HOURS)
                                                                        .build();

    public BulkReadFlightSqlProducer(BufferAllocator allocator, BulkReadBackend backend)
    {
        this.allocator = allocator;
        this.backend = backend;
    }

    protected static <T> T call(Supplier<T> body)
    {
        try
        {
            return body.get();
        }
        catch (BulkReadException e)
        {
            throw e.toFlightException();
        }
    }

    // ----- statements -----

    /** A statement on a table or a virtual table, resolved for the current schema. */
    protected final class Resolved
    {
        final BulkReadStatement statement;
        final BulkReadBackend.VirtualStatement virtual;

        Resolved(BulkReadStatement statement, BulkReadBackend.VirtualStatement virtual)
        {
            this.statement = statement;
            this.virtual = virtual;
        }

        Schema resultSchema()
        {
            return statement != null ? statement.resultSchema() : virtual.resultSchema();
        }

        Schema parameterSchema()
        {
            return statement != null ? statement.parameterSchema() : virtual.parameterSchema();
        }

        List<AbstractType<?>> parameterTypes()
        {
            if (virtual != null)
                return virtual.parameterTypes();
            List<AbstractType<?>> types = new ArrayList<>();
            for (BulkReadStatement.Parameter p : statement.parameters)
                types.add(p.type.isMultiCell() ? p.type.freeze() : p.type);
            return types;
        }
    }

    protected Resolved resolve(String sql)
    {
        BulkReadStatement cached = statements.getIfPresent(sql);
        if (cached != null && backend.table(cached.table.keyspace, cached.table.name) == cached.table)
            return new Resolved(cached, null);

        SelectAst ast = BulkReadStatement.parse(sql);
        org.apache.cassandra.cql3.QualifiedName name = BulkReadStatement.tableName(ast);
        TableMetadata table = backend.table(name.getKeyspace(), name.getName());
        if (table != null && table.isVirtual())
            return new Resolved(null, backend.prepareVirtual(FlightRequest.current(), sql, table));
        BulkReadStatement statement = BulkReadStatement.analyze(sql, ast, backend::table);
        statements.put(sql, statement);
        return new Resolved(statement, null);
    }

    @Override
    public void createPreparedStatement(ActionCreatePreparedStatementRequest request, CallContext context, StreamListener<Result> listener)
    {
        try
        {
            Resolved resolved = resolve(request.getQuery());
            if (resolved.statement != null)
            {
                backend.validate(resolved.statement);
                backend.authorize(FlightRequest.current(), resolved.statement);
            }
            ActionCreatePreparedStatementResult result =
                ActionCreatePreparedStatementResult.newBuilder()
                                                   .setPreparedStatementHandle(ByteString.copyFrom(BulkReadHandle.unbound(request.getQuery()).serialize()))
                                                   .setDatasetSchema(ByteString.copyFrom(resolved.resultSchema().serializeAsMessage()))
                                                   .setParameterSchema(ByteString.copyFrom(resolved.parameterSchema().serializeAsMessage()))
                                                   .build();
            listener.onNext(new Result(Any.pack(result).toByteArray()));
            listener.onCompleted();
        }
        catch (BulkReadException e)
        {
            listener.onError(e.toFlightException());
        }
        catch (FlightRuntimeException e)
        {
            listener.onError(e);
        }
    }

    @Override
    public void closePreparedStatement(ActionClosePreparedStatementRequest request, CallContext context, StreamListener<Result> listener)
    {
        // Handles hold no state on the node.
        listener.onCompleted();
    }

    @Override
    public Runnable acceptPutPreparedStatementQuery(CommandPreparedStatementQuery command, CallContext context,
                                                    FlightStream flightStream, StreamListener<PutResult> ackStream)
    {
        FlightRequest request = FlightRequest.current();
        return () -> {
            try
            {
                BulkReadHandle handle = BulkReadHandle.deserialize(command.getPreparedStatementHandle().toByteArray());
                Resolved resolved = io.grpc.Context.current().withValue(FlightRequest.KEY, request).call(() -> resolve(handle.sql));
                List<AbstractType<?>> types = resolved.parameterTypes();
                List<ByteBuffer> values = null;
                while (flightStream.next())
                {
                    VectorSchemaRoot root = flightStream.getRoot();
                    if (root.getRowCount() == 0)
                        continue;
                    if (values != null || root.getRowCount() != 1)
                        throw BulkReadException.unsupported("Bind exactly one row of parameters per split");
                    if (root.getFieldVectors().size() != types.size())
                        throw BulkReadException.unsupported("Expected " + types.size() + " parameters, got " + root.getFieldVectors().size());
                    values = new ArrayList<>(types.size());
                    for (int i = 0; i < types.size(); i++)
                        values.add(read(root, i, types.get(i)));
                }
                if (values == null)
                    throw BulkReadException.unsupported("No parameters were bound");
                byte[] bound = new BulkReadHandle(handle.sql, values).serialize();
                byte[] result = DoPutPreparedStatementResult.newBuilder()
                                                            .setPreparedStatementHandle(ByteString.copyFrom(bound))
                                                            .build()
                                                            .toByteArray();
                try (ArrowBuf buf = allocator.buffer(result.length))
                {
                    buf.writeBytes(result);
                    ackStream.onNext(PutResult.metadata(buf));
                }
                ackStream.onCompleted();
            }
            catch (BulkReadException e)
            {
                ackStream.onError(e.toFlightException());
            }
            catch (FlightRuntimeException e)
            {
                ackStream.onError(e);
            }
            catch (Exception e)
            {
                ackStream.onError(CallStatus.INTERNAL.withCause(e).withDescription(String.valueOf(e.getMessage())).toRuntimeException());
            }
        };
    }

    private static ByteBuffer read(VectorSchemaRoot root, int index, AbstractType<?> type)
    {
        try
        {
            return ArrowValueReader.read(root.getVector(index), 0, type);
        }
        catch (RuntimeException e)
        {
            throw BulkReadException.unsupported("Parameter " + index + " does not match the parameter schema: " + e.getMessage());
        }
    }

    @Override
    public FlightInfo getFlightInfoPreparedStatement(CommandPreparedStatementQuery command, CallContext context, FlightDescriptor descriptor)
    {
        return call(() -> flightInfo(BulkReadHandle.deserialize(command.getPreparedStatementHandle().toByteArray()), descriptor));
    }

    @Override
    public FlightInfo getFlightInfoStatement(CommandStatementQuery command, CallContext context, FlightDescriptor descriptor)
    {
        return call(() -> flightInfo(BulkReadHandle.unbound(command.getQuery()), descriptor));
    }

    private FlightInfo flightInfo(BulkReadHandle handle, FlightDescriptor descriptor)
    {
        FlightRequest request = FlightRequest.current();
        Resolved resolved = resolve(handle.sql);
        long epoch = request.planEpoch();
        if (resolved.statement != null)
        {
            BulkReadStatement statement = resolved.statement;
            checkBound(statement, handle);
            backend.validate(statement);
            backend.authorize(request, statement);
            if (epoch >= 0)
                backend.checkReplicas(statement, rangeValue(statement.rangeStart, handle), rangeValue(statement.rangeEnd, handle), epoch);
        }
        else if (handle.values.size() != resolved.parameterTypes().size())
        {
            throw BulkReadException.unsupported("Expected " + resolved.parameterTypes().size() + " bound parameters, got " + handle.values.size());
        }
        BulkReadHandle.Ticket ticket = new BulkReadHandle.Ticket(handle, epoch, request.startAfterPartitionKey());
        TicketStatementQuery query = TicketStatementQuery.newBuilder()
                                                         .setStatementHandle(ByteString.copyFrom(ticket.serialize()))
                                                         .build();
        FlightEndpoint endpoint = new FlightEndpoint(new Ticket(Any.pack(query).toByteArray()));
        return new FlightInfo(resolved.resultSchema(), descriptor, Collections.singletonList(endpoint), -1, -1);
    }

    private static void checkBound(BulkReadStatement statement, BulkReadHandle handle)
    {
        if (handle.values.size() != statement.parameters.size())
            throw BulkReadException.unsupported("Expected " + statement.parameters.size() + " bound parameters, got "
                                                + handle.values.size() + "; bind the split's values first");
    }

    /** The value of a token bound: a bound value or a literal. */
    public static long rangeValue(Expression bound, BulkReadHandle handle)
    {
        if (bound instanceof Expression.BindMarker)
        {
            ByteBuffer value = handle.values.get(((Expression.BindMarker) bound).ordinal);
            if (value == null)
                throw BulkReadException.unsupported("The token bounds must not be null");
            return LongType.instance.compose(value);
        }
        Object literal = ((Expression.Literal) bound).value;
        try
        {
            return literal instanceof Long ? (Long) literal : Long.parseLong(String.valueOf(literal));
        }
        catch (NumberFormatException e)
        {
            throw BulkReadException.unsupported("A token bound must be a bigint: " + literal);
        }
    }

    @Override
    public SchemaResult getSchemaStatement(CommandStatementQuery command, CallContext context, FlightDescriptor descriptor)
    {
        return call(() -> new SchemaResult(resolve(command.getQuery()).resultSchema()));
    }

    @Override
    public SchemaResult getSchemaPreparedStatement(CommandPreparedStatementQuery command, CallContext context, FlightDescriptor descriptor)
    {
        return call(() -> new SchemaResult(resolve(BulkReadHandle.deserialize(command.getPreparedStatementHandle().toByteArray()).sql).resultSchema()));
    }

    @Override
    public void getStreamStatement(TicketStatementQuery ticketQuery, CallContext context, ServerStreamListener listener)
    {
        try
        {
            FlightRequest request = FlightRequest.current();
            BulkReadHandle.Ticket ticket = BulkReadHandle.Ticket.deserialize(ticketQuery.getStatementHandle().toByteArray());
            Resolved resolved = resolve(ticket.handle.sql);
            if (resolved.statement == null)
            {
                backend.readVirtual(request, resolved.virtual, ticket.handle.values, allocator, listener);
                return;
            }
            BulkReadStatement statement = resolved.statement;
            checkBound(statement, ticket.handle);
            backend.authorize(request, statement);
            // The DoGet call's own headers win over the ones captured in the ticket.
            long epoch = request.planEpoch() >= 0 ? request.planEpoch() : ticket.epoch;
            ByteBuffer startAfter = request.startAfterPartitionKey() != null ? request.startAfterPartitionKey() : ticket.startAfterPartitionKey;
            if (epoch >= 0)
                backend.checkReplicas(statement, rangeValue(statement.rangeStart, ticket.handle), rangeValue(statement.rangeEnd, ticket.handle), epoch);
            backend.read(request, statement, ticket.handle.values, new BulkReadHandle.Ticket(ticket.handle, epoch, startAfter), allocator, listener);
        }
        catch (BulkReadException e)
        {
            listener.error(e.toFlightException());
        }
        catch (FlightRuntimeException e)
        {
            listener.error(e);
        }
        catch (RuntimeException e)
        {
            logger.warn("Bulk read failed", e);
            listener.error(FlightErrorReason.READ_FAILURE.toException(String.valueOf(e)));
        }
    }

    @Override
    public void getStreamPreparedStatement(CommandPreparedStatementQuery command, CallContext context, ServerStreamListener listener)
    {
        listener.error(FlightErrorReason.UNSUPPORTED.toException("Use the ticket returned by GetFlightInfo"));
    }

    @Override
    public Runnable acceptPutStatement(CommandStatementUpdate command, CallContext context, FlightStream flightStream, StreamListener<PutResult> ackStream)
    {
        return () -> ackStream.onError(FlightErrorReason.UNSUPPORTED.toException("Bulk reads are read only"));
    }

    @Override
    public Runnable acceptPutPreparedStatementUpdate(CommandPreparedStatementUpdate command, CallContext context, FlightStream flightStream, StreamListener<PutResult> ackStream)
    {
        return () -> ackStream.onError(FlightErrorReason.UNSUPPORTED.toException("Bulk reads are read only"));
    }

    // ----- GetSqlInfo -----

    protected SqlInfoWriter sqlInfo()
    {
        return new SqlInfoWriter().string(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_NAME_VALUE, backend.serverName())
                                  .string(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_VERSION_VALUE, backend.serverVersion())
                                  .string(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_ARROW_VERSION_VALUE, "19.0.0")
                                  .bool(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_READ_ONLY_VALUE, true)
                                  .bool(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_SQL_VALUE, true)
                                  .bool(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_SUBSTRAIT_VALUE, false)
                                  .int32(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_TRANSACTION_VALUE,
                                         FlightSql.SqlSupportedTransaction.SQL_SUPPORTED_TRANSACTION_NONE_VALUE)
                                  .bool(FlightSql.SqlInfo.FLIGHT_SQL_SERVER_CANCEL_VALUE, false)
                                  .string(FlightSql.SqlInfo.SQL_IDENTIFIER_QUOTE_CHAR_VALUE, "\"")
                                  .string(FlightSql.SqlInfo.SQL_SEARCH_STRING_ESCAPE_VALUE, "\\")
                                  .stringList(FlightSqlContract.SQL_INFO_SUPPORTED_CONTRACT_VERSIONS, FlightSqlContract.SUPPORTED_CONTRACT_VERSIONS)
                                  .stringList(FlightSqlContract.SQL_INFO_FEATURES, backend.features())
                                  .stringList(FlightSqlContract.SQL_INFO_PUSHED_FILTER_OPERATORS, backend.pushedFilterOperators())
                                  .string(FlightSqlContract.SQL_INFO_PARTITIONER, backend.partitioner())
                                  .bigint(FlightSqlContract.SQL_INFO_BULK_READ_SLOTS, backend.bulkReadSlots());
    }

    @Override
    public FlightInfo getFlightInfoSqlInfo(CommandGetSqlInfo request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_SQL_INFO_SCHEMA, descriptor);
    }

    @Override
    public void getStreamSqlInfo(CommandGetSqlInfo command, CallContext context, ServerStreamListener listener)
    {
        try (VectorSchemaRoot root = sqlInfo().write(allocator, command.getInfoList()))
        {
            listener.start(root);
            listener.putNext();
        }
        listener.completed();
    }

    // ----- catalog calls -----

    private FlightInfo catalogInfo(Message command, Schema schema, FlightDescriptor descriptor)
    {
        Ticket ticket = new Ticket(Any.pack(command).toByteArray());
        return new FlightInfo(schema, descriptor, Collections.singletonList(new FlightEndpoint(ticket)), -1, -1);
    }

    private void sendEmpty(Schema schema, ServerStreamListener listener)
    {
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator))
        {
            root.setRowCount(0);
            listener.start(root);
            listener.putNext();
        }
        listener.completed();
    }

    @Override
    public FlightInfo getFlightInfoCatalogs(CommandGetCatalogs request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_CATALOGS_SCHEMA, descriptor);
    }

    @Override
    public void getStreamCatalogs(CallContext context, ServerStreamListener listener)
    {
        // Cassandra has no catalog level.
        sendEmpty(Schemas.GET_CATALOGS_SCHEMA, listener);
    }

    @Override
    public FlightInfo getFlightInfoSchemas(CommandGetDbSchemas request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_SCHEMAS_SCHEMA, descriptor);
    }

    @Override
    public void getStreamSchemas(CommandGetDbSchemas command, CallContext context, ServerStreamListener listener)
    {
        String pattern = command.hasDbSchemaFilterPattern() ? command.getDbSchemaFilterPattern() : null;
        try (VectorSchemaRoot root = VectorSchemaRoot.create(Schemas.GET_SCHEMAS_SCHEMA, allocator))
        {
            root.allocateNew();
            VarCharVector names = (VarCharVector) root.getVector("db_schema_name");
            int rows = 0;
            for (String keyspace : backend.keyspaces())
                if (SqlPattern.matches(pattern, keyspace))
                    names.setSafe(rows++, keyspace.getBytes(StandardCharsets.UTF_8));
            root.setRowCount(rows);
            listener.start(root);
            listener.putNext();
        }
        listener.completed();
    }

    @Override
    public FlightInfo getFlightInfoTables(CommandGetTables request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, request.getIncludeSchema() ? Schemas.GET_TABLES_SCHEMA : Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, descriptor);
    }

    /** The table type a table is listed with. */
    public static String tableType(TableMetadata table)
    {
        return table.isView() ? "VIEW" : table.isVirtual() ? "VIRTUAL TABLE" : "TABLE";
    }

    @Override
    public void getStreamTables(CommandGetTables command, CallContext context, ServerStreamListener listener)
    {
        String schemaPattern = command.hasDbSchemaFilterPattern() ? command.getDbSchemaFilterPattern() : null;
        String tablePattern = command.hasTableNameFilterPattern() ? command.getTableNameFilterPattern() : null;
        List<String> types = command.getTableTypesList();
        boolean includeSchema = command.getIncludeSchema();
        Schema schema = includeSchema ? Schemas.GET_TABLES_SCHEMA : Schemas.GET_TABLES_SCHEMA_NO_SCHEMA;
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator))
        {
            root.allocateNew();
            listener.start(root);
            VarCharVector keyspaces = (VarCharVector) root.getVector("db_schema_name");
            VarCharVector names = (VarCharVector) root.getVector("table_name");
            VarCharVector tableTypes = (VarCharVector) root.getVector("table_type");
            VarBinaryVector schemas = includeSchema ? (VarBinaryVector) root.getVector("table_schema") : null;
            int rows = 0;
            for (String keyspace : backend.keyspaces())
            {
                if (!SqlPattern.matches(schemaPattern, keyspace))
                    continue;
                for (TableMetadata table : backend.tables(keyspace))
                {
                    String type = tableType(table);
                    if (!SqlPattern.matches(tablePattern, table.name) || (!types.isEmpty() && !types.contains(type)))
                        continue;
                    keyspaces.setSafe(rows, keyspace.getBytes(StandardCharsets.UTF_8));
                    names.setSafe(rows, table.name.getBytes(StandardCharsets.UTF_8));
                    tableTypes.setSafe(rows, type.getBytes(StandardCharsets.UTF_8));
                    if (schemas != null)
                        schemas.setSafe(rows, tableSchema(table).serializeAsMessage());
                    if (++rows == CATALOG_BATCH_ROWS)
                    {
                        root.setRowCount(rows);
                        listener.putNext();
                        root.allocateNew();
                        rows = 0;
                    }
                }
            }
            if (rows > 0)
            {
                root.setRowCount(rows);
                listener.putNext();
            }
        }
        listener.completed();
    }

    /** The schema of SELECT * on the table. */
    public static Schema tableSchema(TableMetadata table)
    {
        List<Field> fields = new ArrayList<>();
        java.util.Iterator<ColumnMetadata> columns = table.allColumnsInSelectOrder();
        while (columns.hasNext())
        {
            ColumnMetadata column = columns.next();
            try
            {
                fields.add(ArrowTypeMapping.columnField(table, column, column.name.toString()));
            }
            catch (UnsupportedArrowTypeException e)
            {
                // A column whose type has no mapping cannot be read; leave it out of the listed schema.
            }
        }
        return new Schema(fields);
    }

    @Override
    public FlightInfo getFlightInfoTableTypes(CommandGetTableTypes request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_TABLE_TYPES_SCHEMA, descriptor);
    }

    @Override
    public void getStreamTableTypes(CallContext context, ServerStreamListener listener)
    {
        try (VectorSchemaRoot root = VectorSchemaRoot.create(Schemas.GET_TABLE_TYPES_SCHEMA, allocator))
        {
            root.allocateNew();
            VarCharVector types = (VarCharVector) root.getVector("table_type");
            String[] values = { "TABLE", "VIEW", "VIRTUAL TABLE" };
            for (int i = 0; i < values.length; i++)
                types.setSafe(i, values[i].getBytes(StandardCharsets.UTF_8));
            root.setRowCount(values.length);
            listener.start(root);
            listener.putNext();
        }
        listener.completed();
    }

    @Override
    public FlightInfo getFlightInfoPrimaryKeys(CommandGetPrimaryKeys request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_PRIMARY_KEYS_SCHEMA, descriptor);
    }

    @Override
    public void getStreamPrimaryKeys(CommandGetPrimaryKeys command, CallContext context, ServerStreamListener listener)
    {
        try (VectorSchemaRoot root = VectorSchemaRoot.create(Schemas.GET_PRIMARY_KEYS_SCHEMA, allocator))
        {
            root.allocateNew();
            int rows = 0;
            TableMetadata table = command.hasDbSchema() ? backend.table(command.getDbSchema(), command.getTable()) : null;
            if (table != null)
            {
                VarCharVector keyspace = (VarCharVector) root.getVector("db_schema_name");
                VarCharVector tableName = (VarCharVector) root.getVector("table_name");
                VarCharVector column = (VarCharVector) root.getVector("column_name");
                IntVector sequence = (IntVector) root.getVector("key_sequence");
                VarCharVector keyName = (VarCharVector) root.getVector("key_name");
                for (ColumnMetadata c : table.primaryKeyColumns())
                {
                    keyspace.setSafe(rows, table.keyspace.getBytes(StandardCharsets.UTF_8));
                    tableName.setSafe(rows, table.name.getBytes(StandardCharsets.UTF_8));
                    column.setSafe(rows, c.name.toString().getBytes(StandardCharsets.UTF_8));
                    sequence.setSafe(rows, rows + 1);
                    keyName.setSafe(rows, (c.isPartitionKey() ? "partition_key" : "clustering").getBytes(StandardCharsets.UTF_8));
                    rows++;
                }
            }
            root.setRowCount(rows);
            listener.start(root);
            listener.putNext();
        }
        listener.completed();
    }

    @Override
    public FlightInfo getFlightInfoExportedKeys(CommandGetExportedKeys request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_EXPORTED_KEYS_SCHEMA, descriptor);
    }

    @Override
    public FlightInfo getFlightInfoImportedKeys(CommandGetImportedKeys request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_IMPORTED_KEYS_SCHEMA, descriptor);
    }

    @Override
    public FlightInfo getFlightInfoCrossReference(CommandGetCrossReference request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_CROSS_REFERENCE_SCHEMA, descriptor);
    }

    @Override
    public void getStreamExportedKeys(CommandGetExportedKeys command, CallContext context, ServerStreamListener listener)
    {
        sendEmpty(Schemas.GET_EXPORTED_KEYS_SCHEMA, listener);
    }

    @Override
    public void getStreamImportedKeys(CommandGetImportedKeys command, CallContext context, ServerStreamListener listener)
    {
        sendEmpty(Schemas.GET_IMPORTED_KEYS_SCHEMA, listener);
    }

    @Override
    public void getStreamCrossReference(CommandGetCrossReference command, CallContext context, ServerStreamListener listener)
    {
        sendEmpty(Schemas.GET_CROSS_REFERENCE_SCHEMA, listener);
    }

    @Override
    public FlightInfo getFlightInfoTypeInfo(CommandGetXdbcTypeInfo request, CallContext context, FlightDescriptor descriptor)
    {
        return catalogInfo(request, Schemas.GET_TYPE_INFO_SCHEMA, descriptor);
    }

    @Override
    public void getStreamTypeInfo(CommandGetXdbcTypeInfo request, CallContext context, ServerStreamListener listener)
    {
        sendEmpty(Schemas.GET_TYPE_INFO_SCHEMA, listener);
    }

    @Override
    public void listFlights(CallContext context, org.apache.arrow.flight.Criteria criteria, StreamListener<FlightInfo> listener)
    {
        listener.onCompleted();
    }

    @Override
    public void close()
    {
    }
}
