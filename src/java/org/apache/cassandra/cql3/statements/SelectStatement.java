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
package org.apache.cassandra.cql3.statements;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import javax.annotation.concurrent.ThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.audit.AuditLogContext;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.CqlBuilder;
import org.apache.cassandra.cql3.CqlTransformDeadline;
import org.apache.cassandra.cql3.JoinHashTable;
import org.apache.cassandra.cql3.Ordering;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.StatementSource;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.functions.Function;
import org.apache.cassandra.cql3.restrictions.SingleRestriction;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.restrictions.SubqueryTerms;
import org.apache.cassandra.cql3.selection.RawSelector;
import org.apache.cassandra.cql3.selection.ResultSetBuilder;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.cql3.selection.Selectable.WithFunction;
import org.apache.cassandra.cql3.selection.Selection;
import org.apache.cassandra.cql3.selection.Selection.Selectors;
import org.apache.cassandra.cql3.selection.Selector;
import org.apache.cassandra.cql3.terms.Marker;
import org.apache.cassandra.cql3.terms.Term;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadQuery;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SinglePartitionReadQuery;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.aggregation.GroupMaker;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.view.View;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.metrics.CepGuardrailMetrics;
import org.apache.cassandra.metrics.ClientRequestSizeMetrics;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.AggregationQueryPager;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;

import static java.lang.String.format;
import static org.apache.cassandra.cql3.restrictions.StatementRestrictions.requiresAllowFilteringIfNotSpecified;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkFalse;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNotNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkNull;
import static org.apache.cassandra.cql3.statements.RequestValidations.checkTrue;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;
import static org.apache.cassandra.utils.ByteBufferUtil.UNSET_BYTE_BUFFER;

/**
 * Encapsulates a completely parsed SELECT query, including the target
 * column family, expression, result count, and ordering clause.
 * <p>
 * A number of public methods here are only used internally. However,
 * many of these are made accessible for the benefit of custom
 * QueryHandler implementations, so before reducing their accessibility
 * due consideration should be given.
 * <p>
 * Note that select statements can be accessed by multiple threads, so we cannot rely on mutable attributes.
 */
@ThreadSafe
public class SelectStatement implements CQLStatement.SingleKeyspaceCqlStatement, CQLStatement.ReturningCQLStatement
{
    private static final Logger logger = LoggerFactory.getLogger(SelectStatement.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(SelectStatement.logger, 1, TimeUnit.MINUTES);

    public static final int DEFAULT_PAGE_SIZE = 10000;
    public static final String TOPK_CONSISTENCY_LEVEL_ERROR = "Top-K queries can only be run with consistency level ONE/LOCAL_ONE. Consistency level %s was used.";
    public static final String TOPK_LIMIT_ERROR = "Top-K queries must have a limit specified and the limit must be less than the query page size";
    public static final String TOPK_PARTITION_LIMIT_ERROR = "Top-K queries do not support per-partition limits";
    public static final String TOPK_AGGREGATION_ERROR = "Top-K queries can not be run with aggregation";
    public static final String TOPK_CONSISTENCY_LEVEL_WARNING = "Top-K queries can only be run with consistency level ONE " +
                                                                "/ LOCAL_ONE / NODE_LOCAL. Consistency level %s was requested. " +
                                                                "Downgrading the consistency level to %s.";
    public static final String TOPK_PAGE_SIZE_WARNING = "Top-K queries do not support paging and the page size is set to %d, " +
                                                        "which is less than LIMIT %d. The page size has been set to %d to match the LIMIT.";

    public final VariableSpecifications bindVariables;
    public final TableMetadata table;
    public final Parameters parameters;
    private final Selection selection;
    private final Term limit;
    private final Term perPartitionLimit;
    private final SelectOptions selectOptions;

    private final StatementRestrictions restrictions;

    private final boolean isReversed;

    /**
     * The {@code Factory} used to create the {@code AggregationSpecification}.
     */
    private final AggregationSpecification.Factory aggregationSpecFactory;

    /**
     * The comparator used to orders results when multiple keys are selected (using IN).
     */
    private final ColumnComparator<List<byte[]>> orderingComparator;

    private final List<Function> functions;

    /**
     * The resolved ORDER BY key when a single-partition, non-clustering-column sort is routed to
     * the arena, or null.  Set at prepare time and gated by the arena aggregation flag.
     */
    private final org.apache.cassandra.cql3.selection.arena.ArenaOrdering arenaOrdering;

    /**
     * The ROW_NUMBER window function this query carries, or null.  Set at prepare time and gated by
     * the window function flag.  When present, the arena owns the query, sorts the single partition
     * by the window ORDER BY, and appends the rank as a trailing bigint column.
     */
    private final WindowSpec windowSpec;

    /**
     * The broadcast hash JOIN this query carries, or null.  Set at prepare time and gated by the join
     * flag.  When present, this statement's table is the probe (streamed) side and {@code joinSpec}
     * holds the prepared build side plus the resolved equi-join columns.  Research POC.
     */
    private final JoinSpec joinSpec;

    public final StatementSource source;

    // Used by forSelection below
    public static final Parameters defaultParameters = new Parameters(Collections.emptyList(),
                                                                       Collections.emptyList(),
                                                                       false,
                                                                       false,
                                                                       false);

    public SelectStatement(TableMetadata table,
                           VariableSpecifications bindVariables,
                           Parameters parameters,
                           Selection selection,
                           StatementRestrictions restrictions,
                           boolean isReversed,
                           AggregationSpecification.Factory aggregationSpecFactory,
                           ColumnComparator<List<byte[]>> orderingComparator,
                           Term limit,
                           Term perPartitionLimit,
                           StatementSource source,
                           SelectOptions selectOptions,
                           org.apache.cassandra.cql3.selection.arena.ArenaOrdering arenaOrdering,
                           WindowSpec windowSpec,
                           JoinSpec joinSpec)
    {
        this.table = table;
        this.bindVariables = bindVariables;
        this.selection = selection;
        this.restrictions = restrictions;
        this.isReversed = isReversed;
        this.aggregationSpecFactory = aggregationSpecFactory;
        this.orderingComparator = orderingComparator;
        this.parameters = parameters;
        this.limit = limit;
        this.perPartitionLimit = perPartitionLimit;
        this.source = source;
        this.selectOptions = selectOptions;
        this.arenaOrdering = arenaOrdering;
        this.windowSpec = windowSpec;
        this.joinSpec = joinSpec;
        this.functions = findAllFunctions();
    }

    /**
     * A resolved ROW_NUMBER window function.  It holds the column the rank is ordered by and the
     * output name of the rank column.  The rank column is always the trailing column of the result.
     */
    public static final class WindowSpec
    {
        private final ColumnMetadata orderingColumn;
        private final ColumnIdentifier rankColumnName;

        WindowSpec(ColumnMetadata orderingColumn, ColumnIdentifier rankColumnName)
        {
            this.orderingColumn = orderingColumn;
            this.rankColumnName = rankColumnName;
        }

        ColumnMetadata orderingColumn()
        {
            return orderingColumn;
        }

        ColumnIdentifier rankColumnName()
        {
            return rankColumnName;
        }
    }

    /**
     * @return {@code true} if this query carries a ROW_NUMBER window function.  When {@code false},
     * the window code paths are never entered.  Research POC.
     */
    public boolean hasWindow()
    {
        return windowSpec != null;
    }

    /**
     * @return {@code true} if this query carries a broadcast hash JOIN.  When {@code false}, the join
     * code paths are never entered.  Research POC.
     */
    public boolean hasJoin()
    {
        return joinSpec != null;
    }

    /**
     * A resolved broadcast hash JOIN.  This statement's own table is the probe (streamed) side; the
     * build side is prepared here as a standalone {@code SELECT * FROM t2} and fully materialized at
     * the coordinator before the probe read runs.
     *
     * <p>The build side is hashed on the serialized value of {@code buildKey} (at {@code buildKeyIndex}
     * in the build result row).  Each probe row is matched on the serialized value of {@code probeKey}
     * (at {@code probeKeyIndex} in the probe result row).  When the user did not select the probe key,
     * it is added to the probe result set only to drive the match (the CASSANDRA-4911 trick) and is
     * sliced off before the rows are concatenated; {@code probeKeySynthetic} records that.</p>
     *
     * <p>{@code combinedMetadata} is the shipped probe columns followed by the shipped build columns.</p>
     */
    public static final class JoinSpec
    {
        private final SelectStatement buildSide;
        private final ColumnMetadata probeKey;
        private final ColumnMetadata buildKey;
        private final ResultSet.ResultMetadata combinedMetadata;
        private final int buildKeyIndex;
        private final int probeKeyIndex;
        private final boolean probeKeySynthetic;
        // Serialized width of the join key when the fixed-width primitive long path applies, else -1.
        private final int primitiveKeyWidth;

        JoinSpec(SelectStatement buildSide,
                 ColumnMetadata probeKey,
                 ColumnMetadata buildKey,
                 ResultSet.ResultMetadata combinedMetadata,
                 int buildKeyIndex,
                 int probeKeyIndex,
                 boolean probeKeySynthetic,
                 int primitiveKeyWidth)
        {
            this.buildSide = buildSide;
            this.probeKey = probeKey;
            this.buildKey = buildKey;
            this.combinedMetadata = combinedMetadata;
            this.buildKeyIndex = buildKeyIndex;
            this.probeKeyIndex = probeKeyIndex;
            this.probeKeySynthetic = probeKeySynthetic;
            this.primitiveKeyWidth = primitiveKeyWidth;
        }
    }

    /**
     * The unresolved JOIN clause captured by the grammar: {@code JOIN t2 ON t1.a = t2.b}.  It holds only
     * names; {@link RawStatement#prepare} resolves them against the two tables and builds the
     * {@link JoinSpec}.  Research POC (CQL_JOIN_ENABLED).
     */
    public static final class RawJoin
    {
        public final QualifiedName joinTable;
        public final ColumnIdentifier leftTable;
        public final ColumnIdentifier leftColumn;
        public final ColumnIdentifier rightTable;
        public final ColumnIdentifier rightColumn;

        public RawJoin(QualifiedName joinTable,
                       ColumnIdentifier leftTable,
                       ColumnIdentifier leftColumn,
                       ColumnIdentifier rightTable,
                       ColumnIdentifier rightColumn)
        {
            this.joinTable = joinTable;
            this.leftTable = leftTable;
            this.leftColumn = leftColumn;
            this.rightTable = rightTable;
            this.rightColumn = rightColumn;
        }
    }

    /**
     * Builds the result metadata for a window query: the columns the user requested, followed by a
     * trailing {@code bigint} rank column.  This is distinct from the metadata the arena uses to
     * buffer rows, which counts only the projected columns and no rank.  The columns added to the
     * result set only to drive the sort (CASSANDRA-4911) are excluded here, so the client sees just
     * the requested columns plus the rank.
     */
    private ResultSet.ResultMetadata getWindowResultMetadata()
    {
        ResultSet.ResultMetadata base = getResultMetadata();
        List<ColumnSpecification> names = new ArrayList<>(base.requestNames());
        names.add(new ColumnSpecification(table.keyspace,
                                          table.name,
                                          windowSpec.rankColumnName(),
                                          LongType.instance));
        return new ResultSet.ResultMetadata(names);
    }

    @Override
    public ImmutableList<ColumnSpecification> getBindVariables()
    {
        return bindVariables.getImmutableBindVariables();
    }

    @Override
    public short[] getPartitionKeyBindVariableIndexes()
    {
        return bindVariables.getPartitionKeyBindVariableIndexes(table, table);
    }

    @Override
    public Iterable<Function> getFunctions()
    {
        return functions;
    }

    private List<Function> findAllFunctions()
    {
        List<Function> functions = new ArrayList<>();
        addFunctionsTo(functions);
        if (functions.isEmpty())
        {
            functions = Collections.emptyList(); // to avoid a new Iterator object creation during each authorization
        }

        return functions;
    }

    @Override
    public boolean eligibleAsPreparedStatement()
    {
        return true;
    }

    private void addFunctionsTo(List<Function> functions)
    {
        selection.addFunctionsTo(functions);
        restrictions.addFunctionsTo(functions);

        if (aggregationSpecFactory != null)
            aggregationSpecFactory.addFunctionsTo(functions);

        if (limit != null)
            limit.addFunctionsTo(functions);

        if (perPartitionLimit != null)
            perPartitionLimit.addFunctionsTo(functions);
    }

    /**
     * The columns to fetch internally for this SELECT statement (which can be more than the one selected by the
     * user as it also include any restricted column in particular).
     */
    public ColumnFilter queriedColumns()
    {
        return selection.newSelectors(QueryOptions.DEFAULT).getColumnFilter();
    }

    // Creates a simple select based on the given selection.
    // Note that the results select statement should not be used for actual queries, but only for processing already
    // queried data through processColumnFamily.
    static SelectStatement forSelection(TableMetadata table, Selection selection)
    {
        return new SelectStatement(table,
                                   VariableSpecifications.empty(),
                                   defaultParameters,
                                   selection,
                                   StatementRestrictions.empty(StatementType.SELECT, table),
                                   false,
                                   null,
                                   null,
                                   null,
                                   null,
                                   StatementSource.INTERNAL,
                                   SelectOptions.EMPTY,
                                   null,
                                   null,
                                   null);
    }

    @Override
    public ResultSet.ResultMetadata getResultMetadata()
    {
        // A JOIN ships the combined shape (probe columns then build columns), which the driver sees on
        // PREPARE and in the result.  The probe read itself uses selection.getResultMetadata() directly.
        // Research POC (CQL_JOIN_ENABLED).
        if (hasJoin())
            return joinSpec.combinedMetadata;
        return selection.getResultMetadata();
    }

    public void authorize(ClientState state) throws InvalidRequestException, UnauthorizedException
    {
        // AUTH: authorize every inner subquery statement too.  execute() does not call authorize(), so
        // without this the inner table's SELECT permission would be bypassed (privilege escalation).
        for (SelectStatement inner : getSubquerySelectStatements())
            inner.authorize(state);

        // AUTH: authorize the JOIN build side too.  execute() reads it directly, so its SELECT
        // permission must be checked here or it would be bypassed.
        if (hasJoin())
            joinSpec.buildSide.authorize(state);

        if (table.isView())
        {
            TableMetadataRef baseTable = View.findBaseTable(keyspace(), table());
            if (baseTable != null)
                state.ensureTablePermission(baseTable, Permission.SELECT);
        }
        else
        {
            state.ensureTablePermission(table, Permission.SELECT);
        }

        for (Function function : getFunctions())
            state.ensurePermission(Permission.EXECUTE, function);

        if (table.hasMaskedColumns() &&
            !state.hasTablePermission(table, Permission.UNMASK) &&
            !state.hasTablePermission(table, Permission.SELECT_MASKED))
        {
            List<ColumnMetadata> queriedMaskedColumns = table.columns()
                                                             .stream()
                                                             .filter(ColumnMetadata::isMasked)
                                                             .filter(restrictions::isRestricted)
                                                             .collect(Collectors.toList());

            if (!queriedMaskedColumns.isEmpty())
                throw new UnauthorizedException(format("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, " +
                                                       "cannot query masked columns %s",
                                                       state.getUser().getName(), keyspace(), table(), queriedMaskedColumns));
        }
    }

    public void validate(ClientState state) throws InvalidRequestException
    {
        if (parameters.allowFiltering && !SchemaConstants.isSystemKeyspace(table.keyspace))
            Guardrails.allowFilteringEnabled.ensureEnabled(state);
    }

    @Override
    public ResultMessage.Rows execute(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        ConsistencyLevel cl = options.getConsistency();
        checkNotNull(cl, "Invalid empty consistency level");

        cl.validateForRead();
        if (Guardrails.readConsistencyLevels.enabled(state.getClientState())) // to avoid EnumSet allocation
            Guardrails.readConsistencyLevels.guard(EnumSet.of(cl), state.getClientState());

        long nowInSec = options.getNowInSeconds(state);

        // Resolve any uncorrelated IN-subqueries once, at the coordinator, before building the outer
        // read.  The resolved partition-key value lists ride on the returned options.  No-op when the
        // query uses no subquery.  Research POC (CQL_SUBQUERY_ENABLED).
        if (hasSubqueries())
            options = resolveSubqueries(options, state.getClientState(), nowInSec, requestTime, false);

        // Resolve the JOIN build side once, at the coordinator, before building the probe read.  The
        // materialized, hashed build side rides on the returned options.  No-op without a JOIN.
        // Research POC (CQL_JOIN_ENABLED).
        if (hasJoin())
            options = resolveJoin(options, state.getClientState(), nowInSec, requestTime, false);

        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int pageSize = options.getPageSize();
        boolean unmask = !table.hasMaskedColumns() || state.getClientState().hasTablePermission(table, Permission.UNMASK);

        Selectors selectors = selection.newSelectors(options);
        AggregationSpecification aggregationSpec = getAggregationSpec(options);
        DataLimits limit = getDataLimits(userLimit, userPerPartitionLimit, pageSize, aggregationSpec);

        // Handle additional validation for topK queries
        if (restrictions.isTopK())
        {
            checkFalse(aggregationSpec != null, TOPK_AGGREGATION_ERROR);

            // We aren't going to allow SERIAL at all, so we can error out on those.
            checkFalse(options.getConsistency() == ConsistencyLevel.LOCAL_SERIAL ||
                       options.getConsistency() == ConsistencyLevel.SERIAL,
                       String.format(TOPK_CONSISTENCY_LEVEL_ERROR, options.getConsistency()));

            if (options.getConsistency().needsReconciliation())
            {
                ConsistencyLevel supplied = options.getConsistency();
                ConsistencyLevel downgrade = supplied.isDatacenterLocal() ? ConsistencyLevel.LOCAL_ONE : ConsistencyLevel.ONE;

                options = QueryOptions.withConsistencyLevel(options, downgrade);

                ClientWarn.instance.warn(String.format(TOPK_CONSISTENCY_LEVEL_WARNING, supplied, downgrade));
            }

            checkFalse(limit.isUnlimited(), TOPK_LIMIT_ERROR);

            checkFalse(limit.perPartitionCount() != DataLimits.NO_LIMIT, TOPK_PARTITION_LIMIT_ERROR);

            if (pageSize > 0 && pageSize < limit.count())
            {
                int oldPageSize = pageSize;
                pageSize = limit.count();
                limit = getDataLimits(userLimit, userPerPartitionLimit, pageSize, aggregationSpec);
                options = QueryOptions.withPageSize(options, pageSize);
                ClientWarn.instance.warn(String.format(TOPK_PAGE_SIZE_WARNING, oldPageSize, limit.count(), pageSize));
            }
        }

        ReadQuery query = getQuery(options, state.getClientState(), selectors.getColumnFilter(), nowInSec, limit, PotentialTxnConflicts.DISALLOW);

        if (options.isReadThresholdsEnabled())
            query.trackWarnings();
        ResultMessage.Rows rows;

        // C1/C2: a query with subqueries must run in a single execute() call so the inner query
        // resolves exactly once.  For a non-aggregate query, force the single-page branch regardless of
        // the client page size, so the driver never round-trips for more pages (which would re-resolve
        // the inner).  An aggregate query already returns a single client result through the
        // aggregation pager in one execute() call, so it stays on the else branch.
        if (aggregationSpec == null && (hasSubqueries() || hasWindow() || hasJoin() || pageSize <= 0 || (query.limits().count() <= pageSize) || query.isTopK()))
        {
            rows = execute(query, options, state.getClientState(), selectors, nowInSec, userLimit, null, requestTime, unmask);
        }
        else
        {
            QueryPager pager = getPager(query, options);

            rows = execute(state,
                           Pager.forDistributedQuery(pager, cl, state.getClientState()),
                           options,
                           selectors,
                           pageSize,
                           nowInSec,
                           userLimit,
                           aggregationSpec,
                           requestTime,
                           unmask);
        }
        if (!SchemaConstants.isSystemKeyspace(table.keyspace))
            ClientRequestSizeMetrics.recordReadResponseMetrics(rows, restrictions, selection);

        return rows;
    }

    public AggregationSpecification getAggregationSpec(QueryOptions options)
    {
        return aggregationSpecFactory == null ? null : aggregationSpecFactory.newInstance(options);
    }

    public boolean hasAggregation()
    {
        return aggregationSpecFactory != null;
    }

    /**
     * @return {@code true} if this statement has one or more uncorrelated IN-subqueries in its WHERE
     * clause.  When {@code false}, the subquery code paths are never entered.  Research POC.
     */
    public boolean hasSubqueries()
    {
        return !restrictions.getSubqueries().isEmpty();
    }

    /**
     * Resolves every uncorrelated IN-subquery once, at the coordinator, and returns query options that
     * carry the resolved partition-key value lists keyed by subquery slot id.  Each inner query inherits
     * the outer consistency level and runs fully materialized and unpaged.  Call this before building the
     * outer {@code ReadQuery}.  See {@link SubqueryTerms}.
     */
    private QueryOptions resolveSubqueries(QueryOptions options, ClientState state, long nowInSec, Dispatcher.RequestTime requestTime, boolean internal)
    {
        List<SubqueryTerms> subqueries = restrictions.getSubqueries();
        Map<Long, List<ByteBuffer>> resolved = new LinkedHashMap<>(subqueries.size());
        ConsistencyLevel cl = options.getConsistency();
        for (SubqueryTerms subquery : subqueries)
            resolved.put(subquery.slotId(), subquery.resolve(state, cl, nowInSec, requestTime, internal));
        return QueryOptions.withSubqueryResults(options, resolved);
    }

    /**
     * Materializes the JOIN build side once, at the coordinator, and hashes it on the build-key value.
     * The build side is a standalone {@code SELECT * FROM t2}; it is read fully and unpaged at the outer
     * consistency level.  The read is capped at {@code partitionKeysInSelectFailThreshold + 1} rows and
     * then checked against the guardrail, so an oversized build side fails loudly.  A null build key is
     * skipped (INNER JOIN never matches it).  The resulting hash rides on the returned options.
     *
     * @return the options with the build hash attached (see {@link QueryOptions#withJoinResult}).
     */
    private QueryOptions resolveJoin(QueryOptions options, ClientState state, long nowInSec, Dispatcher.RequestTime requestTime, boolean internal)
    {
        SelectStatement build = joinSpec.buildSide;
        ConsistencyLevel consistency = options.getConsistency();

        // The join materializes both sides at the coordinator, so cap the build side at a configurable
        // row limit.  A cap of 0 or less disables the check.  Read one extra row so an oversized build
        // side is caught after materialization.
        long maxRows = org.apache.cassandra.config.DatabaseDescriptor.getCqlJoinMaxRows();
        // Read one extra row past the cap so an oversized build side is caught after materialization.  A
        // cap at or above Integer.MAX_VALUE cannot be expressed as an int read limit, so leave the read
        // uncapped; the long comparison below still governs and a result list can never exceed such a cap.
        int cap = (maxRows > 0 && maxRows < Integer.MAX_VALUE) ? (int) (maxRows + 1) : DataLimits.NO_LIMIT;

        // The build side reads its own table, so derive its unmask from the caller's UNMASK permission on
        // the BUILD table, exactly as the probe does for its own table (execute() and executeInternal()).
        // The distributed path skips the permission check when the build table has no masked column.
        boolean buildUnmask = internal
                              ? state.hasTablePermission(build.table, Permission.UNMASK)
                              : !build.table.hasMaskedColumns() || state.hasTablePermission(build.table, Permission.UNMASK);

        QueryOptions buildOptions = QueryOptions.forInternalCalls(consistency, Collections.emptyList());
        Selectors buildSelectors = build.selection.newSelectors(buildOptions);
        ColumnFilter columnFilter = buildSelectors.getColumnFilter();

        ReadQuery query = build.getQuery(buildOptions,
                                         state,
                                         columnFilter,
                                         nowInSec,
                                         cap,
                                         DataLimits.NO_LIMIT,
                                         cap,
                                         null,
                                         PotentialTxnConflicts.DISALLOW);

        // A fixed-width, byte-canonical key (int, bigint, ...) uses a primitive long-keyed map that
        // avoids the per-probe ByteBuffer.wrap allocation and the byte-walk content hash.  Every other
        // key type keeps the general ByteBuffer map.  The JoinHashTable seam hides which one backs the
        // hash, so the build loop below keys on the raw bytes and never branches per row.
        boolean primitiveKey = joinSpec.primitiveKeyWidth > 0;
        boolean useArena = org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_JOIN_ENABLED.getBoolean();
        JoinHashTable joinHash;
        org.apache.cassandra.cql3.selection.arena.ArenaJoinHash arenaHash = null;
        int rowCount;

        // Isolate the build read's client warnings from the outer client, then restore the outer state.
        // This only bypasses the CQL client-request warnings; the lower-level coordinator and table read
        // metrics still count the inner read (see SubqueryTerms.resolve).
        ClientWarn.State savedWarnState = ClientWarn.instance.get();
        ClientWarn.instance.captureWarnings();
        try
        {
            ResultSet buildRows;
            if (internal)
            {
                try (ReadExecutionController controller = query.executionController();
                     PartitionIterator data = query.executeInternal(controller))
                {
                    buildRows = build.process(data, nowInSec, buildUnmask, state);
                }
            }
            else
            {
                try (PartitionIterator data = query.execute(consistency, state, requestTime))
                {
                    buildRows = build.process(data, nowInSec, buildUnmask, state);
                }
            }

            rowCount = buildRows.rows.size();
            // The build side is read; the hash build below is CPU-bound work on the request thread, no
            // longer covered by the read timeout.  Arm the transform deadline so a slow build fails fast
            // instead of holding the coordinator thread and the materialized rows.
            CqlTransformDeadline buildDeadline = CqlTransformDeadline.arm();

            if (useArena)
            {
                // Arena path: build the hash off-heap with ArenaJoinHash.
                long maxQueryBytes = org.apache.cassandra.config.DatabaseDescriptor.getCqlArenaAggregationMaxQueryBytes();
                long deadlineNanos = requestTime.computeDeadline(org.apache.cassandra.config.DatabaseDescriptor.getReadRpcTimeout(java.util.concurrent.TimeUnit.NANOSECONDS));
                try
                {
                    arenaHash = org.apache.cassandra.cql3.selection.arena.ArenaJoinHash.build(
                        buildRows.rows,
                        joinSpec.buildKeyIndex,
                        build.selection.getResultMetadata().names.size(),
                        joinSpec.primitiveKeyWidth,
                        maxQueryBytes,
                        deadlineNanos);
                    joinHash = arenaHash;
                }
                catch (org.apache.cassandra.cql3.selection.arena.ArenaCapacityException e)
                {
                    // A capacity breach is a user-facing limit: surface it as an invalid request naming
                    // the knob to raise.
                    throw invalidRequest(e.getMessage());
                }
            }
            else
            {
                // On-heap path: build the hash with QueryOptions.JoinHash.
                QueryOptions.JoinHash onHeapHash = primitiveKey
                                                   ? new QueryOptions.JoinHash(new QueryOptions.LongJoinHash(16))
                                                   : new QueryOptions.JoinHash(new HashMap<>());
                int buildIndex = 0;
                for (List<byte[]> buildRow : buildRows.rows)
                {
                    if ((buildIndex++ & CqlTransformDeadline.CHECK_MASK) == 0)
                        buildDeadline.check();
                    byte[] keyBytes = buildRow.get(joinSpec.buildKeyIndex);
                    // INNER JOIN: a null build key can never match a probe key, so drop it from the hash.
                    if (keyBytes == null)
                        continue;
                    onHeapHash.getOrCreate(keyBytes).add(buildRow);
                }
                joinHash = onHeapHash;
            }
        }
        finally
        {
            ClientWarn.instance.set(savedWarnState);
        }

        // Fail loudly when the build side exceeds the cap, naming the table and the threshold.
        if (maxRows > 0 && rowCount > maxRows)
        {
            CepGuardrailMetrics.instance.joinMaxRowsRejected();
            throw invalidRequest("JOIN build side %s has more than %d rows (cassandra.cql.join.max_rows); " +
                                 "refine the query or raise the limit.", build.table(), maxRows);
        }

        return QueryOptions.withJoinResult(options, joinHash);
    }

    /**
     * Packs the raw serialized bytes of a fixed-width (<= 8 bytes) join key into a long, big-endian.
     * All values of a given fixed-width type share the same length, so this is a collision-free
     * bijection: two keys pack to the same long only when their bytes are equal.  Shared by the build
     * side, the probe side, and the JMH bench so all three key the map identically.
     */
    public static long packJoinKey(byte[] keyBytes)
    {
        return JoinHashTable.packJoinKey(keyBytes);
    }

    /**
     * @return the prepared inner SELECT statements of this statement's IN-subqueries, in order.  Used
     * for authorization and prepared-statement cache invalidation.  Empty when there is no subquery.
     */
    public List<SelectStatement> getSubquerySelectStatements()
    {
        List<SubqueryTerms> subqueries = restrictions.getSubqueries();
        List<SelectStatement> statements = new ArrayList<>(subqueries.size());
        for (SubqueryTerms subquery : subqueries)
            statements.add(subquery.innerStatement());
        return statements;
    }

    public ReadQuery getQuery(QueryOptions options, long nowInSec) throws RequestValidationException
    {
        Selectors selectors = selection.newSelectors(options);
        return getQuery(options,
                        ClientState.forInternalCalls(),
                        selectors.getColumnFilter(),
                        nowInSec,
                        getLimit(options),
                        getPerPartitionLimit(options),
                        options.getPageSize(),
                        getAggregationSpec(options),
                        PotentialTxnConflicts.DISALLOW);
    }

    public ReadQuery getQuery(QueryOptions options,
                              ClientState state,
                              ColumnFilter columnFilter,
                              long nowInSec,
                              int userLimit,
                              int perPartitionLimit,
                              int pageSize,
                              AggregationSpecification aggregationSpec,
                              PotentialTxnConflicts potentialTxnConflicts)
    {
        DataLimits limit = getDataLimits(userLimit, perPartitionLimit, pageSize, aggregationSpec);

        return getQuery(options, state, columnFilter, nowInSec, limit, potentialTxnConflicts);
    }

    public ReadQuery getQuery(QueryOptions options,
                              ClientState state,
                              ColumnFilter columnFilter,
                              long nowInSec,
                              DataLimits limit,
                              PotentialTxnConflicts potentialTxnConflicts)
    {
        RowFilter rowFilter = getRowFilter(options, state);

        if (restrictions.isKeyRange())
        {
            if (restrictions.usesSecondaryIndexing() && !SchemaConstants.isLocalSystemKeyspace(table.keyspace))
                Guardrails.nonPartitionRestrictedIndexQueryEnabled.ensureEnabled(state);

            return getRangeCommand(options, state, columnFilter, rowFilter, limit, nowInSec, potentialTxnConflicts);
        }

        if (restrictions.usesSecondaryIndexing() && !rowFilter.isStrict())
            return getRangeCommand(options, state, columnFilter, rowFilter, limit, nowInSec, potentialTxnConflicts);

        return getSliceCommands(options, state, columnFilter, rowFilter, limit, nowInSec, potentialTxnConflicts);
    }

    private ResultMessage.Rows execute(ReadQuery query,
                                       QueryOptions options,
                                       ClientState state,
                                       Selectors selectors,
                                       long nowInSec,
                                       int userLimit,
                                       AggregationSpecification aggregationSpec,
                                       Dispatcher.RequestTime requestTime,
                                       boolean unmask)
    {
        try (PartitionIterator data = query.execute(options.getConsistency(), state, requestTime))
        {
            return processResults(data, options, selectors, nowInSec, userLimit, aggregationSpec, unmask, state, requestTime);
        }
    }

    @Override
    public AuditLogContext getAuditLogContext()
    {
        return new AuditLogContext(AuditLogEntryType.SELECT, keyspace(), table.name);
    }

    // Simple wrapper class to avoid some code duplication
    private static abstract class Pager
    {
        protected QueryPager pager;

        protected Pager(QueryPager pager)
        {
            this.pager = pager;
        }

        public static Pager forInternalQuery(QueryPager pager, ReadExecutionController executionController)
        {
            return new InternalPager(pager, executionController);
        }

        public static Pager forDistributedQuery(QueryPager pager, ConsistencyLevel consistency, ClientState clientState)
        {
            return new NormalPager(pager, consistency, clientState);
        }

        public boolean isExhausted()
        {
            return pager.isExhausted();
        }

        public PagingState state()
        {
            return pager.state();
        }

        public abstract PartitionIterator fetchPage(int pageSize, Dispatcher.RequestTime requestTime);

        public static class NormalPager extends Pager
        {
            private final ConsistencyLevel consistency;
            private final ClientState clientState;

            private NormalPager(QueryPager pager, ConsistencyLevel consistency, ClientState clientState)
            {
                super(pager);
                this.consistency = consistency;
                this.clientState = clientState;
            }

            public PartitionIterator fetchPage(int pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.fetchPage(pageSize, consistency, clientState, requestTime);
            }
        }

        public static class InternalPager extends Pager
        {
            private final ReadExecutionController executionController;

            private InternalPager(QueryPager pager, ReadExecutionController executionController)
            {
                super(pager);
                this.executionController = executionController;
            }

            public PartitionIterator fetchPage(int pageSize, Dispatcher.RequestTime requestTime)
            {
                return pager.fetchPageInternal(pageSize, executionController);
            }
        }
    }

    private ResultMessage.Rows execute(QueryState state,
                                       Pager pager,
                                       QueryOptions options,
                                       Selectors selectors,
                                       int pageSize,
                                       long nowInSec,
                                       int userLimit,
                                       AggregationSpecification aggregationSpec,
                                       Dispatcher.RequestTime requestTime,
                                       boolean unmask)
    {
        Guardrails.pageSize.guard(pageSize, table(), false, state.getClientState());

        if (aggregationSpecFactory != null)
        {
            if (!restrictions.hasPartitionKeyRestrictions())
            {
                warn("Aggregation query used without partition key");
                noSpamLogger.warn(String.format("Aggregation query used without partition key on table %s.%s, aggregation type: %s",
                                                 keyspace(), table(), aggregationSpec.kind()));
            }
            else if (restrictions.keyIsInRelation())
            {
                warn("Aggregation query used on multiple partition keys (IN restriction)");
                noSpamLogger.warn(String.format("Aggregation query used on multiple partition keys (IN restriction) on table %s.%s, aggregation type: %s",
                                                 keyspace(), table(), aggregationSpec.kind()));
            }
        }

        // We can't properly do post-query ordering if we page (see #6722)
        // For GROUP BY or aggregation queries we always page internally even if the user has turned paging off
        checkFalse(pageSize > 0 && needsPostQueryOrdering(),
                  "Cannot page queries with both ORDER BY and a IN restriction on the partition key;"
                  + " you must either remove the ORDER BY or the IN and sort client side, or disable paging for this query");

        ResultMessage.Rows msg;
        try (PartitionIterator page = pager.fetchPage(pageSize, requestTime))
        {
            msg = processResults(page, options, selectors, nowInSec, userLimit, aggregationSpec, unmask, state.getClientState(), requestTime);
        }

        // Please note that the isExhausted state of the pager only gets updated when we've closed the page, so this
        // shouldn't be moved inside the 'try' above.
        if (!pager.isExhausted() && !pager.pager.isTopK())
            msg.result.metadata.setHasMorePages(pager.state());

        return msg;
    }

    private void warn(String msg)
    {
        logger.warn(msg);
        ClientWarn.instance.warn(msg);
    }

    private ResultMessage.Rows processResults(PartitionIterator partitions,
                                              QueryOptions options,
                                              Selectors selectors,
                                              long nowInSec,
                                              int userLimit,
                                              AggregationSpecification aggregationSpec,
                                              boolean unmask,
                                              ClientState state,
                                              Dispatcher.RequestTime requestTime) throws RequestValidationException
    {
        ResultSet rset = process(partitions, options, selectors, nowInSec, userLimit, aggregationSpec, unmask, state, requestTime);
        return new ResultMessage.Rows(rset);
    }

    @Override
    public ResultMessage.Rows executeLocally(QueryState state, QueryOptions options) throws RequestExecutionException, RequestValidationException
    {
        return executeInternal(state, options, options.getNowInSeconds(state), Dispatcher.RequestTime.forImmediateExecution());
    }

    public ResultMessage.Rows executeInternal(QueryState state,
                                              QueryOptions options,
                                              long nowInSec,
                                              Dispatcher.RequestTime requestTime)
    {
        // Resolve any uncorrelated IN-subqueries once before building the read.  No-op without a
        // subquery.  Research POC (CQL_SUBQUERY_ENABLED).
        if (hasSubqueries())
            options = resolveSubqueries(options, state.getClientState(), nowInSec, requestTime, true);

        // Resolve the JOIN build side once, at the coordinator, before building the probe read.  No-op
        // without a JOIN.  Research POC (CQL_JOIN_ENABLED).
        if (hasJoin())
            options = resolveJoin(options, state.getClientState(), nowInSec, requestTime, true);

        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        int pageSize = options.getPageSize();
        boolean unmask = state.getClientState().hasTablePermission(table, Permission.UNMASK);

        Selectors selectors = selection.newSelectors(options);
        AggregationSpecification aggregationSpec = getAggregationSpec(options);
        ReadQuery query = getQuery(options,
                                   state.getClientState(),
                                   selectors.getColumnFilter(),
                                   nowInSec,
                                   userLimit,
                                   userPerPartitionLimit,
                                   pageSize,
                                   aggregationSpec,
                                   PotentialTxnConflicts.ALLOW);

        try (ReadExecutionController executionController = query.executionController())
        {
            // C1/C2: a query with subqueries must run in a single execute() call so the inner query
            // resolves exactly once.  For a non-aggregate query, force the single-page branch regardless of
            // the client page size, so the driver never round-trips for more pages (which would re-resolve
            // the inner).  An aggregate query already returns a single client result through the
            // aggregation pager in one execute() call, so it stays on the else branch.
            if (aggregationSpec == null && (hasSubqueries() || hasWindow() || hasJoin() || pageSize <= 0 || (query.limits().count() <= pageSize) || query.isTopK()))
            {
                try (PartitionIterator data = query.executeInternal(executionController))
                {
                    return processResults(data, options, selectors, nowInSec, userLimit, null, unmask, state.getClientState(), requestTime);
                }
            }

            QueryPager pager = getPager(query, options);

            return execute(state,
                           Pager.forInternalQuery(pager, executionController),
                           options,
                           selectors,
                           pageSize,
                           nowInSec,
                           userLimit,
                           aggregationSpec,
                           requestTime,
                           unmask);
        }
    }

    private QueryPager getPager(ReadQuery query, QueryOptions options)
    {
        QueryPager pager = query.getPager(options.getPagingState(), options.getProtocolVersion());

        if (aggregationSpecFactory == null || query.isEmpty())
            return pager;

        return new AggregationQueryPager(pager, query.limits());
    }

    public Map<DecoratedKey, List<Row>> executeRawInternal(QueryOptions options, ClientState state, long nowInSec) throws RequestExecutionException, RequestValidationException
    {
        int userLimit = getLimit(options);
        int userPerPartitionLimit = getPerPartitionLimit(options);
        if (options.getPageSize() > 0)
            throw new IllegalStateException();
        if (aggregationSpecFactory != null)
            throw new IllegalStateException();

        Selectors selectors = selection.newSelectors(options);
        ReadQuery query = getQuery(options, state, selectors.getColumnFilter(), nowInSec, userLimit, userPerPartitionLimit, Integer.MAX_VALUE, null, PotentialTxnConflicts.ALLOW);

        Map<DecoratedKey, List<Row>> result = Collections.emptyMap();
        try (ReadExecutionController executionController = query.executionController())
        {
            try (PartitionIterator data = query.executeInternal(executionController))
            {
                while (data.hasNext())
                {
                    try (RowIterator in = data.next())
                    {
                        List<Row> out = Collections.emptyList();
                        while (in.hasNext())
                        {
                            switch (out.size())
                            {
                                case 0:  out = Collections.singletonList(in.next()); break;
                                case 1:  out = new ArrayList<>(out);
                                default: out.add(in.next());
                            }
                        }
                        switch (result.size())
                        {
                            case 0:  result = Collections.singletonMap(in.partitionKey(), out); break;
                            case 1:  result = new TreeMap<>(result);
                            default: result.put(in.partitionKey(), out);
                        }
                    }
                }
                return result;
            }
        }
    }

    public ResultSet process(PartitionIterator partitions, long nowInSec, boolean unmask, ClientState state) throws InvalidRequestException
    {
        QueryOptions options = QueryOptions.DEFAULT;
        Selectors selectors = selection.newSelectors(options);
        return process(partitions, options, selectors, nowInSec, getLimit(options), getAggregationSpec(options), unmask, state,
                       Dispatcher.RequestTime.forImmediateExecution());
    }

    @Override
    public String keyspace()
    {
        return table.keyspace;
    }

    public String table()
    {
        return table.name;
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public Selection getSelection()
    {
        return selection;
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public StatementRestrictions getRestrictions()
    {
        return restrictions;
    }

    public boolean isPartitionRangeQuery()
    {
        return isForPartitionRange(restrictions);
    }

    private ReadQuery getSliceCommands(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                       RowFilter rowFilter, DataLimits limit, long nowInSec, PotentialTxnConflicts potentialTxnConflicts)
    {
        List<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
        if (keys.isEmpty())
            return ReadQuery.empty(table);

        if (restrictions.keyIsInRelation())
        {
            Guardrails.partitionKeysInSelect.guard(keys.size(), table.name, false, state);
        }

        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        if (filter == null || filter.isEmpty(table.comparator))
            return ReadQuery.empty(table);

        List<DecoratedKey> decoratedKeys;
        if (keys.size() == 1) // reduce allocations in collections for keys
        {
            ByteBuffer key = keys.get(0);
            QueryProcessor.validateKey(key);
            decoratedKeys = Collections.singletonList(table.partitioner.decorateKey(key));
        }
        else
        {
            decoratedKeys = new ArrayList<>(keys.size());
            for (ByteBuffer key : keys)
            {
                QueryProcessor.validateKey(key);
                decoratedKeys.add(table.partitioner.decorateKey(key));
            }
        }

        SinglePartitionReadQuery.Group<? extends SinglePartitionReadQuery> group =
            SinglePartitionReadQuery.createGroup(table, nowInSec, columnFilter, rowFilter, limit, decoratedKeys, filter, potentialTxnConflicts);

        // If there's a secondary index that the commands can use, have it validate the request parameters.
        group.maybeValidateIndex(selectOptions);

        return group;
    }

    /**
     * Returns the slices fetched by this SELECT, assuming an internal call (no bound values in particular).
     * <p>
     * Note that if the SELECT intrinsically selects rows by names, we convert them into equivalent slices for
     * the purpose of this method. This is used for MVs to restrict what needs to be read when we want to read
     * everything that could be affected by a given view (and so, if the view SELECT statement has restrictions
     * on the clustering columns, we can restrict what we read).
     */
    public Slices clusteringIndexFilterAsSlices()
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        if (filter instanceof ClusteringIndexSliceFilter)
            return ((ClusteringIndexSliceFilter)filter).requestedSlices();

        Slices.Builder builder = new Slices.Builder(table.comparator);
        for (Clustering<?> clustering: ((ClusteringIndexNamesFilter)filter).requestedRows())
            builder.add(Slice.make(clustering));
        return builder.build();
    }

    /**
     * Returns a read command that can be used internally to query all the rows queried by this SELECT for a
     * give key (used for materialized views).
     */
    public SinglePartitionReadCommand internalReadForView(DecoratedKey key, long nowInSec)
    {
        QueryOptions options = QueryOptions.forInternalCalls(Collections.emptyList());
        ClientState state = ClientState.forInternalCalls();
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
        RowFilter rowFilter = getRowFilter(options, state);
        return SinglePartitionReadCommand.create(table, nowInSec, columnFilter, rowFilter, DataLimits.NONE, key, filter);
    }

    /**
     * The {@code RowFilter} for this SELECT, assuming an internal call (no bound values in particular).
     */
    public RowFilter rowFilterForInternalCalls()
    {
        return getRowFilter(QueryOptions.forInternalCalls(Collections.emptyList()), ClientState.forInternalCalls());
    }

    private ReadQuery getRangeCommand(QueryOptions options, ClientState state, ColumnFilter columnFilter,
                                      RowFilter rowFilter, DataLimits limit, long nowInSec, PotentialTxnConflicts potentialTxnConflicts)
    {
        ClusteringIndexFilter clusteringIndexFilter = makeClusteringIndexFilter(options, state, columnFilter);
        if (clusteringIndexFilter == null)
            return ReadQuery.empty(table);

        // The LIMIT provided by the user is the number of CQL row he wants returned.
        // We want to have getRangeSlice to count the number of columns, not the number of keys.
        AbstractBounds<PartitionPosition> keyBounds = restrictions.getPartitionKeyBounds(options);
        if (keyBounds == null)
            return ReadQuery.empty(table);

        ReadQuery command =
            PartitionRangeReadQuery.create(table, nowInSec, columnFilter, rowFilter, limit, new DataRange(keyBounds, clusteringIndexFilter), potentialTxnConflicts);

        // If there's a secondary index that the command can use, have it validate the request parameters.
        command.maybeValidateIndex(selectOptions);

        return command;
    }

    private ClusteringIndexFilter makeClusteringIndexFilter(QueryOptions options, ClientState state, ColumnFilter columnFilter)
    {
        if (parameters.isDistinct)
        {
            // We need to be able to distinguish between partition having live rows and those that don't. But
            // doing so is not trivial since "having a live row" depends potentially on
            //   1) when the query is performed, due to TTLs
            //   2) how thing reconcile together between different nodes
            // so that it's hard to really optimize properly internally. So to keep it simple, we simply query
            // for the first row of the partition and hence uses Slices.ALL. We'll limit it to the first live
            // row however in getLimit().
            return new ClusteringIndexSliceFilter(Slices.ALL, false);
        }

        if (restrictions.isColumnRange())
        {
            Slices slices = makeSlices(options);
            if (slices == Slices.NONE && !selection.containsStaticColumns())
                return null;

            return new ClusteringIndexSliceFilter(slices, isReversed);
        }

        NavigableSet<Clustering<?>> clusterings = getRequestedRows(options, state);
        // We can have no clusterings if either we're only selecting the static columns, or if we have
        // a 'IN ()' for clusterings. In that case, we still want to query if some static columns are
        // queried. But we're fine otherwise.
        if (clusterings.isEmpty() && columnFilter.fetchedColumns().statics.isEmpty())
            return null;

        return new ClusteringIndexNamesFilter(clusterings, isReversed);
    }

    @VisibleForTesting
    public Slices makeSlices(QueryOptions options) throws InvalidRequestException
    {
        return restrictions.getSlices(options);
    }

    private DataLimits getDataLimits(int userLimit,
                                     int perPartitionLimit,
                                     int pageSize,
                                     AggregationSpecification aggregationSpec)
    {
        int cqlRowLimit = DataLimits.NO_LIMIT;
        int cqlPerPartitionLimit = DataLimits.NO_LIMIT;

        // If we do post ordering we need to get all the results sorted before we can trim them.
        if (aggregationSpec != AggregationSpecification.AGGREGATE_EVERYTHING)
        {
            // If arena owns ordering/limiting on non-clustering key, read must see all rows before LIMIT
            boolean arenaOwnsOrdering = false;
            try
            {
                org.apache.cassandra.cql3.selection.arena.ArenaOperatorPlan plan =
                    org.apache.cassandra.cql3.selection.arena.ArenaOperatorPlan.plan(this, selection, restrictions, table, arenaOrdering);
                arenaOwnsOrdering = plan.isArenaOwned() && plan.needsSort();
            }
            catch (Exception e)
            {
                // Planning failed: fall back to the standard limit.  This branch decides whether the
                // arena, not the read, applies the LIMIT, so log the reason rather than hiding it.
                logger.warn("Arena ordering planning failed; using the standard row limit", e);
                arenaOwnsOrdering = false;
            }

            if (arenaOwnsOrdering || hasJoin())
            {
                // A JOIN applies the user LIMIT to the concatenated result, not to the probe read.
                // The probe side must stream every row so no match is lost.  process() trims after the
                // join.  Research POC (CQL_JOIN_ENABLED).
                cqlRowLimit = DataLimits.NO_LIMIT;
            }
            // If we aren't need post-query ordering but we are doing index ordering (currently ANN only) then
            // we do need to use the user limit.
            else if (!needsPostQueryOrdering() || needIndexOrdering())
            {
                cqlRowLimit = userLimit;
            }
            cqlPerPartitionLimit = perPartitionLimit;
        }

        // Group by and aggregation queries will always be paged internally to avoid OOM.
        // If the user provided a pageSize we'll use that to page internally (because why not), otherwise we use our default
        if (pageSize <= 0)
            pageSize = DEFAULT_PAGE_SIZE;

        // Aggregation queries work fine on top of the group by paging but to maintain
        // backward compatibility we need to use the old way.
        if (aggregationSpec != null && aggregationSpec != AggregationSpecification.AGGREGATE_EVERYTHING)
        {
            if (parameters.isDistinct)
                return DataLimits.distinctLimits(cqlRowLimit);

            return DataLimits.groupByLimits(cqlRowLimit,
                                            cqlPerPartitionLimit,
                                            pageSize,
                                            aggregationSpec);
        }

        if (parameters.isDistinct)
            return cqlRowLimit == DataLimits.NO_LIMIT ? DataLimits.DISTINCT_NONE : DataLimits.distinctLimits(cqlRowLimit);

        return DataLimits.cqlLimits(cqlRowLimit, cqlPerPartitionLimit);
    }

    /**
     * Returns the limit specified by the user.
     * May be used by custom QueryHandler implementations
     *
     * @return the limit specified by the user or <code>DataLimits.NO_LIMIT</code> if no value
     * as been specified.
     */
    public int getLimit(QueryOptions options)
    {
        return getLimit(limit, options);
    }

    public boolean isLimitMarker()
    {
        return limit instanceof Marker;
    }

    /**
     * Returns the per partition limit specified by the user.
     * May be used by custom QueryHandler implementations
     *
     * @return the per partition limit specified by the user or <code>DataLimits.NO_LIMIT</code> if no value
     * as been specified.
     */
    public int getPerPartitionLimit(QueryOptions options)
    {
        return getLimit(perPartitionLimit, options);
    }

    private int getLimit(Term limit, QueryOptions options)
    {
        int userLimit = DataLimits.NO_LIMIT;

        if (limit != null)
        {
            ByteBuffer b = checkNotNull(limit.bindAndGet(options), "Invalid null value of limit");
            // treat UNSET limit value as 'unlimited'
            if (b != UNSET_BYTE_BUFFER)
            {
                try
                {
                    Int32Type.instance.validate(b);
                    userLimit = Int32Type.instance.compose(b);
                    checkTrue(userLimit > 0, "LIMIT must be strictly positive");
                }
                catch (MarshalException e)
                {
                    throw new InvalidRequestException("Invalid limit value");
                }
            }
        }
        return userLimit;
    }

    private NavigableSet<Clustering<?>> getRequestedRows(QueryOptions options, ClientState state) throws InvalidRequestException
    {
        // Note: getRequestedColumns don't handle static columns, but due to CASSANDRA-5762
        // we always do a slice for CQL3 tables, so it's ok to ignore them here
        assert !restrictions.isColumnRange();
        return restrictions.getClusteringColumns(options, state);
    }

    /**
     * May be used by custom QueryHandler implementations
     */
    public RowFilter getRowFilter(QueryOptions options, ClientState state) throws InvalidRequestException
    {
        IndexRegistry indexRegistry = IndexRegistry.obtain(table);
        RowFilter filter = restrictions.getRowFilter(indexRegistry, options);

        if (filter.needsReconciliation() && filter.isMutableIntersection() && restrictions.needFiltering(table))
            Guardrails.intersectFilteringQueryEnabled.ensureEnabled(state);

        return filter;
    }

    private ResultSet process(PartitionIterator partitions,
                              QueryOptions options,
                              Selectors selectors,
                              long nowInSec,
                              int userLimit,
                              AggregationSpecification aggregationSpec,
                              boolean unmask,
                              ClientState state,
                              Dispatcher.RequestTime requestTime) throws InvalidRequestException
    {
        // Arena operator branch (D1)
        org.apache.cassandra.cql3.selection.arena.ArenaOperatorPlan arenaPlan =
            org.apache.cassandra.cql3.selection.arena.ArenaOperatorPlan.plan(this, selection, restrictions, table, arenaOrdering);

        if (arenaPlan.isArenaOwned() && partitions.hasNext())
        {
            // Arena owns this query - single partition, no processPartition call.  A window query
            // ships the augmented metadata (the requested columns plus a trailing rank column) and
            // asks the operator to append the rank; every other query ships its normal metadata.
            // The admission gate waits at most until the query's remaining read timeout.
            //
            // Materialization limits (G3): there is no up-front partition-size eligibility gate here.
            // The arena reads a streaming RowIterator, which exposes no row count or byte size before
            // iteration, so partition size is not cheaply known at this point; a size probe would cost
            // an extra read, which is not worth it.  The transform is instead bounded AS ROWS ARE
            // ADMITTED: ArenaRowBuffer.appendRow checks cassandra.cql.arena_aggregation.max_rows and the
            // per-query byte cap (max_query_bytes) BEFORE each row's bytes are written, so an over-cap
            // query fails fast with an InvalidRequestException naming the knob, before it commits the
            // offending row's scratch.  The row cap also bounds the on-heap materialized result.
            long deadlineNanos = requestTime.computeDeadline(DatabaseDescriptor.getReadRpcTimeout(TimeUnit.NANOSECONDS));
            try (RowIterator partition = partitions.next())
            {
                ResultSet.ResultMetadata arenaMetadata = hasWindow() ? getWindowResultMetadata()
                                                                     : getResultMetadata();
                return org.apache.cassandra.cql3.selection.arena.ArenaAggregationOperator.execute(
                    partition,
                    options,
                    selection,
                    arenaPlan,
                    userLimit,
                    arenaMetadata,
                    table,
                    nowInSec,
                    deadlineNanos,
                    hasWindow());
            }
        }

        // A window query whose single partition is absent has no rows to rank, but must still return
        // the window result shape (the requested columns plus the trailing rank column).
        if (hasWindow() && arenaPlan.isArenaOwned())
            return new ResultSet(getWindowResultMetadata());

        // Existing path (unchanged)
        GroupMaker groupMaker = aggregationSpec == null ? null : aggregationSpec.newGroupMaker();
        // Use the probe selection's own metadata for the builder.  For a JOIN, getResultMetadata()
        // returns the combined probe+build shape, which is not the shape of the probe rows built here.
        ResultSetBuilder result = new ResultSetBuilder(selection.getResultMetadata(), options, selectors, unmask, groupMaker);

        while (partitions.hasNext())
        {
            try (RowIterator partition = partitions.next())
            {
                processPartition(partition, options, result, nowInSec);
            }
        }

        ResultSet cqlRows = result.build();
        maybeWarn(result, options);

        orderResults(cqlRows, options, state);

        // Broadcast hash JOIN: match each probe row against the materialized build side and emit the
        // concatenated rows.  Runs after the probe rows are built and before the user LIMIT is applied,
        // so LIMIT bounds the joined output.  No-op without a JOIN.  Research POC (CQL_JOIN_ENABLED).
        if (hasJoin())
        {
            try
            {
                cqlRows = joinResults(cqlRows, options);
            }
            finally
            {
                // Close the arena join hash if one was used.  The hash is only needed during the join;
                // after joinResults returns, the joined output is fully materialized and the arena scratch
                // can be released.
                JoinHashTable hash = options.getJoinResult();
                if (hash instanceof org.apache.cassandra.cql3.selection.arena.ArenaJoinHash)
                    ((org.apache.cassandra.cql3.selection.arena.ArenaJoinHash) hash).close();
            }
        }

        cqlRows.trim(userLimit);

        return cqlRows;
    }

    /**
     * Performs the broadcast hash JOIN probe.  {@code probeRows} is the fully materialized probe result;
     * its rows carry the shipped probe columns and, at {@code joinSpec.probeKeyIndex}, the probe key (the
     * key is one of the shipped columns when the user selected it, otherwise a trailing non-serialized
     * column added only to drive the match).  The build side is read back from the per-request options.
     *
     * <p>For each probe row, the probe-key value is looked up in the build hash.  Every matching build
     * row produces one output row: the shipped probe columns followed by the shipped build columns.  A
     * null probe key never matches (INNER JOIN).  The result carries {@code joinSpec.combinedMetadata}.</p>
     */
    private ResultSet joinResults(ResultSet probeRows, QueryOptions options)
    {
        JoinHashTable buildHash = options.getJoinResult();
        int probeShipped = selection.getResultMetadata().requestNames().size();

        // Both the probe result and the joined output live in coordinator memory, so cap each at the same
        // configurable row limit as the build side.  A cap of 0 or less disables the check.
        long maxRows = org.apache.cassandra.config.DatabaseDescriptor.getCqlJoinMaxRows();
        if (maxRows > 0 && probeRows.rows.size() > maxRows)
        {
            CepGuardrailMetrics.instance.joinMaxRowsRejected();
            throw invalidRequest("JOIN probe side %s has more than %d rows (cassandra.cql.join.max_rows); " +
                                 "refine the query or raise the limit.", table, maxRows);
        }

        long outputCount = 0;
        ResultSet joined = new ResultSet(joinSpec.combinedMetadata);
        // The build hash is ready; the probe cross-product below is CPU-bound work on the request thread,
        // no longer covered by the read timeout.  Arm the transform deadline so a slow probe (a wide
        // fan-out, or many unmatched probe rows) fails fast instead of holding the coordinator thread.
        CqlTransformDeadline probeDeadline = CqlTransformDeadline.arm();
        long probeChecks = 0;
        for (List<byte[]> probeRow : probeRows.rows)
        {
            // Check per probe row so unmatched rows, which never reach the inner loop, still trip.
            if ((probeChecks++ & CqlTransformDeadline.CHECK_MASK) == 0)
                probeDeadline.check();
            byte[] probeKeyBytes = probeRow.get(joinSpec.probeKeyIndex);
            // INNER JOIN: a null equi-join key matches nothing.
            if (probeKeyBytes == null)
                continue;

            List<List<byte[]>> matches = buildHash.get(probeKeyBytes);
            if (matches == null)
                continue;

            // The shipped probe columns are the leading columns of the probe row; a synthetic probe key
            // sits past them and is dropped here.
            List<byte[]> probeShippedValues = probeRow.subList(0, probeShipped);
            for (List<byte[]> buildRow : matches)
            {
                // Check inside the fan-out so a single hot key matching many build rows still trips.
                if ((probeChecks++ & CqlTransformDeadline.CHECK_MASK) == 0)
                    probeDeadline.check();
                // Fail loudly before the cross-product output grows past the cap, naming the threshold.
                if (maxRows > 0 && ++outputCount > maxRows)
                {
                    CepGuardrailMetrics.instance.joinMaxRowsRejected();
                    throw invalidRequest("JOIN of %s and %s produces more than %d output rows " +
                                         "(cassandra.cql.join.max_rows); refine the query or raise the limit.",
                                         table, joinSpec.buildSide.table(), maxRows);
                }

                List<byte[]> out = new ArrayList<>(probeShipped + buildRow.size());
                out.addAll(probeShippedValues);
                out.addAll(buildRow);
                joined.addRow(out);
            }
        }
        return joined;
    }

    private static byte[][] getPartitionKeyComponentsAsBytes(TableMetadata metadata, DecoratedKey dk)
    {
        ByteBuffer key = dk.getKey();
        if (metadata.partitionKeyColumns().size() != 1 && metadata.partitionKeyType instanceof CompositeType)
        {
            ByteBuffer[] components = ((CompositeType) metadata.partitionKeyType).split(key);
            byte[][] result = new byte[components.length][];
            for (int i = 0; i < components.length; i++)
                result[i] = ByteBufferUtil.getArrayUnsafeNullable(components[i]);
            return result;
        }
        return new byte[][]{ ByteBufferUtil.getArrayUnsafeNullable(key) };
    }

    private void maybeWarn(ResultSetBuilder result, QueryOptions options)
    {
        if (!options.isReadThresholdsEnabled())
            return;
        ColumnFamilyStore store = cfs();
        if (store != null)
            store.metric.coordinatorReadSize.update(result.getSize());
        if (result.shouldWarn(options.getCoordinatorReadSizeWarnThresholdBytes()))
        {
            String msg = String.format("Read on table %s has exceeded the size warning threshold of %,d bytes", table, options.getCoordinatorReadSizeWarnThresholdBytes());
            ClientState state = ClientState.forInternalCalls();
            ClientWarn.instance.warn(msg + " with " + loggableTokens(options, state));
            logger.warn("{} with query {}", msg, asCQL(options, state));
            if (store != null)
                store.metric.coordinatorReadSizeWarnings.mark();
        }
    }

    private void maybeFail(ResultSetBuilder result, QueryOptions options)
    {
        if (!options.isReadThresholdsEnabled())
            return;
        if (result.shouldReject(options.getCoordinatorReadSizeAbortThresholdBytes()))
        {
            String msg = String.format("Read on table %s has exceeded the size failure threshold of %,d bytes", table, options.getCoordinatorReadSizeAbortThresholdBytes());
            ClientState state = ClientState.forInternalCalls();
            String clientMsg = msg + " with " + loggableTokens(options, state);
            ClientWarn.instance.warn(clientMsg);
            logger.warn("{} with query {}", msg, asCQL(options, state));
            ColumnFamilyStore store = cfs();
            if (store != null)
            {
                store.metric.coordinatorReadSizeAborts.mark();
                store.metric.coordinatorReadSize.update(result.getSize());
            }
            // read errors require blockFor and recieved (its in the protocol message), but this isn't known;
            // to work around this, treat the coordinator as the only response we care about and mark it failed
            ReadSizeAbortException exception = new ReadSizeAbortException(clientMsg, options.getConsistency(), 0, 1, true,
                                                                          ImmutableMap.of(FBUtilities.getBroadcastAddressAndPort(), RequestFailureReason.READ_SIZE));
            StorageProxy.recordReadRegularAbort(options.getConsistency(), exception);
            throw exception;
        }
    }

    private ColumnFamilyStore cfs()
    {
        return Schema.instance.getColumnFamilyStoreInstance(table.id);
    }

    // Used by ModificationStatement for CAS operations
    public void processPartition(RowIterator partition, QueryOptions options, ResultSetBuilder result, long nowInSec)
    throws InvalidRequestException
    {
        maybeFail(result, options);
        ProtocolVersion protocolVersion = options.getProtocolVersion();

        byte[][] keyComponents = getPartitionKeyComponentsAsBytes(table, partition.partitionKey());

        Row staticRow = partition.staticRow();
        // If there is no rows, we include the static content if we should and we're done.
        if (!partition.hasNext())
        {
            if (!staticRow.isEmpty() && restrictions.returnStaticContentOnPartitionWithNoRows())
            {
                result.newRow(protocolVersion, partition.partitionKey(), staticRow.clustering(), selection.getColumns());
                maybeFail(result, options);
                for (ColumnMetadata def : selection.getColumns())
                {
                    switch (def.kind)
                    {
                        case PARTITION_KEY:
                            result.add(keyComponents[def.position()]);
                            break;
                        case STATIC:
                            result.add(partition.staticRow().getColumnData(def), nowInSec);
                            break;
                        default:
                            result.add((byte[])null);
                    }
                }
            }
            return;
        }

        while (partition.hasNext())
        {
            Row row = partition.next();
            result.newRow(protocolVersion, partition.partitionKey(), row.clustering(), selection.getColumns());

            // reads aren't failed as soon the size exceeds the failure threshold, they're failed once the failure
            // threshold has been exceeded and we start adding more data. We're slightly more permissive to avoid
            // cases where a row can never be read. Since we only warn/fail after entire rows are read, this will
            // still allow the entire dataset to be read with LIMIT 1 queries, even if every row is oversized
            maybeFail(result, options);

            // Respect selection order
            for (ColumnMetadata def : selection.getColumns())
            {
                switch (def.kind)
                {
                    case PARTITION_KEY:
                        result.add(keyComponents[def.position()]);
                        break;
                    case CLUSTERING:
                        result.add(row.clustering().arrayAt(def.position()));
                        break;
                    case REGULAR:
                        result.add(row.getColumnData(def), nowInSec);
                        break;
                    case STATIC:
                        result.add(staticRow.getColumnData(def), nowInSec);
                        break;
                }
            }
        }
    }

    private boolean needsPostQueryOrdering()
    {
        // We need post-query ordering only for queries with IN on the partition key and an ORDER BY or index restriction reordering
        return restrictions.keyIsInRelation() && !parameters.orderings.isEmpty() || needIndexOrdering();
    }

    private boolean needIndexOrdering()
    {
        return orderingComparator != null && orderingComparator.indexOrdering();
    }

    /**
     * Orders results when multiple keys are selected (using IN).
     * <p>
     * In the case of ANN ordering the rows are first ordered in index column order and then by primary key.
     */
    private void orderResults(ResultSet cqlRows, QueryOptions options, ClientState state)
    {
        if (cqlRows.size() == 0 || !needsPostQueryOrdering())
            return;

        Comparator<List<byte[]>> comparator = orderingComparator.prepareFor(table, getRowFilter(options, state), options);
        if (comparator != null)
            cqlRows.rows.sort(comparator);
    }

    private static boolean isForPartitionRange(StatementRestrictions restrictions)
    {
        return restrictions.isKeyRange() || restrictions.usesSecondaryIndexing();
    }

    public static class RawStatement extends QualifiedStatement
    {
        public final Parameters parameters;
        public final List<RawSelector> selectClause;
        public final WhereClause whereClause;
        public final WhereClause havingClause;
        public final Term.Raw limit;
        public final Term.Raw perPartitionLimit;
        private ClientState state;
        public final StatementSource source;
        public final SelectOptions options;
        /** The raw JOIN clause, or null when the query has none.  Gated by CQL_JOIN_ENABLED.  Research POC. */
        public final RawJoin joinRaw;

        public RawStatement(QualifiedName cfName,
                            Parameters parameters,
                            List<RawSelector> selectClause,
                            WhereClause whereClause,
                            WhereClause havingClause,
                            Term.Raw limit,
                            Term.Raw perPartitionLimit,
                            StatementSource source,
                            SelectOptions options,
                            RawJoin joinRaw)
        {
            super(cfName);
            this.parameters = parameters;
            this.selectClause = selectClause;
            this.whereClause = whereClause;
            this.havingClause = havingClause;
            this.limit = limit;
            this.perPartitionLimit = perPartitionLimit;
            this.source = source;
            this.options = options;
            this.joinRaw = joinRaw;
        }

        public SelectStatement prepare(ClientState state)
        {
            // Cache locally for use by Guardrails
            this.state = state;
            return prepare(state, false, bindVariables);
        }

        public SelectStatement prepare(ClientState state, boolean forView)
        {
            return prepare(state, forView, bindVariables);
        }

        public SelectStatement prepare(VariableSpecifications variableSpecifications)
        {
            return prepare(state, false, variableSpecifications);
        }

        public SelectStatement prepare(boolean forView)
        {
            return prepare(state, forView, bindVariables);
        }

        /**
         * @throws InvalidRequestException if the statement being prepared is invalid
         */
        public SelectStatement prepare(ClientState state, boolean forView, VariableSpecifications variableSpecifications) throws InvalidRequestException
        {
            // Gate HAVING at prepare time.  The grammar parses HAVING unconditionally, but no execution
            // path implements it yet.  Reject it here so a HAVING query never runs unfiltered and
            // silently returns wrong rows.  The message differs by flag so the disabled case points at
            // the flag, while the enabled case is honest that the feature is unfinished.
            if (havingClause != WhereClause.empty() && (!havingClause.relations.isEmpty() || !havingClause.expressions.isEmpty()))
            {
                if (!org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.getBoolean())
                {
                    throw new InvalidRequestException("HAVING clause is not supported when arena aggregation is disabled. " +
                                                      "Enable cassandra.cql.arena_aggregation.enabled to use HAVING.");
                }
                throw new InvalidRequestException("HAVING is not yet supported");
            }

            TableMetadata table = Schema.instance.validateTable(keyspace(), name());

            // Besides actual restrictions (where clauses), prepareRestrictions will include the user-provided index hints,
            // which are needed to determine what indexes to use for the query and to validate whether filtering is needed.
            IndexHints indexHints = options.parseIndexHints(table, IndexRegistry.obtain(table));

            List<Ordering> orderings = getOrderings(table);

            // Detect a ROW_NUMBER window function in the SELECT clause.  It is not projected per row;
            // the arena computes the rank after it sorts the single partition.  Strip it from the
            // projection here and carry it as a WindowSpec.  Its flag is checked first, inside
            // Selectable.WindowFunction.Raw.prepare.  The window ORDER BY becomes the arena sort key.
            WindowSpec windowSpec = null;
            List<RawSelector> projectionClause = selectClause;
            int windowCount = 0;
            int windowIndex = -1;
            for (int i = 0; i < selectClause.size(); i++)
            {
                if (selectClause.get(i).selectable instanceof Selectable.WindowFunction.Raw)
                {
                    windowCount++;
                    windowIndex = i;
                }
            }
            if (windowCount > 0)
            {
                RawSelector windowRaw = selectClause.get(windowIndex);
                // Prepare the window function first so the flag check runs (and rejects when off)
                // before any other work.
                Selectable.WindowFunction windowFn = (Selectable.WindowFunction) windowRaw.selectable.prepare(table);

                checkTrue(windowCount == 1, "Only one window function is supported in the SELECT clause.");
                // The rank is always the trailing result column, so require ROW_NUMBER to be last.
                checkTrue(windowIndex == selectClause.size() - 1,
                          "ROW_NUMBER() must be the last item in the SELECT clause.");

                Ordering windowOrdering = windowFn.ordering().bind(table, variableSpecifications, table);
                ColumnIdentifier rankName = windowRaw.alias != null
                                            ? windowRaw.alias
                                            : new ColumnIdentifier("row_number", true);
                windowSpec = new WindowSpec(windowOrdering.expression.getColumn(), rankName);

                // Remove the window function from the projection; the arena appends the rank.
                projectionClause = new ArrayList<>(selectClause);
                projectionClause.remove(windowIndex);

                // The window ORDER BY is the single arena sort key.  A top-level ORDER BY, if present,
                // must match it exactly.
                orderings = mergeWindowOrdering(orderings, windowOrdering);
            }

            List<Selectable> selectables = RawSelector.toSelectables(projectionClause, table);
            boolean containsOnlyStaticColumns = selectOnlyStaticColumns(table, selectables);

            StatementRestrictions restrictions = prepareRestrictions(state, table, variableSpecifications, orderings, indexHints, containsOnlyStaticColumns, forView);

            // If we order post-query, the sorted column needs to be in the ResultSet for sorting,
            // even if we don't ultimately ship them to the client (CASSANDRA-4911).
            Map<ColumnMetadata, Ordering> orderingColumns = getOrderingColumns(orderings);

            // Reject every window shape the arena cannot rank before it engages, so an unsupported
            // window query fails loudly at prepare instead of mis-ranking at execution.  The aggregate
            // check waits until the aggregation spec is known, below.
            if (windowSpec != null)
                validateWindow(restrictions, orderingColumns, windowSpec);

            // Arena-owned ORDER BY on a non-clustering column: gated by the flag and single-partition
            // only.  When eligible, the ordering columns must be in the result set so the arena can
            // sort by them, and the standard clustering-only ordering validation is bypassed.  A window
            // query always routes to the arena, regardless of the arena aggregation flag.
            boolean arenaOrderBy = windowSpec != null || isArenaNonClusteringOrderBy(restrictions, orderingColumns);

            Set<ColumnMetadata> resultSetOrderingColumns = arenaOrderBy ? orderingColumns.keySet()
                                                                        : getResultSetOrdering(restrictions, orderingColumns);

            Selection selection = prepareSelection(table,
                                                   selectables,
                                                   variableSpecifications,
                                                   resultSetOrderingColumns,
                                                   restrictions);

            if (parameters.isDistinct)
            {
                checkNull(perPartitionLimit, "PER PARTITION LIMIT is not allowed with SELECT DISTINCT queries");
                validateDistinctSelection(table, selection, restrictions);
            }

            AggregationSpecification.Factory aggregationSpecFactory = getAggregationSpecFactory(table,
                                                                                                bindVariables,
                                                                                                selection,
                                                                                                restrictions,
                                                                                                parameters.isDistinct);

            checkFalse(aggregationSpecFactory == AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY
                       && perPartitionLimit != null,
                       "PER PARTITION LIMIT is not allowed with aggregate queries.");

            // The arena computes ROW_NUMBER on its non-aggregate branch, so an aggregate alongside the
            // window would never run.  Reject it loudly here rather than let it fall through.
            if (windowSpec != null)
                checkTrue(aggregationSpecFactory == null, "ROW_NUMBER does not support aggregate functions.");

            ColumnComparator<List<byte[]>> orderingComparator = null;
            boolean isReversed = false;
            org.apache.cassandra.cql3.selection.arena.ArenaOrdering arenaOrdering = null;

            if (!orderingColumns.isEmpty())
            {
                assert !forView;
                verifyOrderingIsAllowed(restrictions, orderingColumns);
                if (arenaOrderBy)
                {
                    // The arena owns the sort.  It compares by type per column and applies the LIMIT
                    // after the sort, so no on-heap comparator or reversed read is needed here.  The
                    // clustering-only rejection in isReversed() is intentionally not reached.
                    arenaOrdering = org.apache.cassandra.cql3.selection.arena.ArenaOrdering.build(selection, orderingColumns);
                }
                else
                {
                    orderingComparator = getOrderingComparator(selection, restrictions, orderingColumns);
                    isReversed = isReversed(table, orderingColumns, restrictions);
                    if (isReversed && orderingComparator != null)
                        orderingComparator = orderingComparator.reverse();
                }
           }

            checkNeedsFiltering(table, restrictions);

            // Broadcast hash JOIN.  Resolve the build side and the equi-join columns here, at prepare
            // time, and reject every shape outside the single supported form.  When the probe key is not
            // in the SELECT list, the selection is rebuilt so the key rides the probe row (CASSANDRA-4911)
            // without being shipped.  No-op without a JOIN.  Research POC (CQL_JOIN_ENABLED).
            JoinSpec joinSpec = null;
            if (joinRaw != null)
            {
                if (!org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED.getBoolean())
                    throw invalidRequest("JOIN is not supported. Enable cassandra.cql.join.enabled to use it.");

                // Only the single supported shape runs.  Reject every feature the join path does not
                // implement, so an unsupported query fails loudly at prepare instead of returning wrong rows.
                checkTrue(windowSpec == null, "JOIN does not support window functions.");
                // GROUP BY sets an aggregation spec too, so reject it before the aggregate guard to give
                // the accurate message.
                checkTrue(parameters.groups.isEmpty(), "JOIN does not support GROUP BY.");
                checkTrue(aggregationSpecFactory == null, "JOIN does not support aggregate functions.");
                checkFalse(parameters.isDistinct, "JOIN does not support SELECT DISTINCT.");
                checkFalse(parameters.isJson, "JOIN does not support SELECT JSON.");
                checkTrue(orderings.isEmpty(), "JOIN does not support ORDER BY.");
                checkNull(perPartitionLimit, "JOIN does not support PER PARTITION LIMIT.");
                checkFalse(!restrictions.getSubqueries().isEmpty(), "JOIN does not support a subquery in the same statement.");

                // The synthetic-key slice assumes the shipped probe columns are the leading columns of the
                // probe row.  A function in the SELECT clause builds a SelectionWithProcessing whose row
                // layout differs, so reject it rather than risk a wrong slice.
                for (Selectable raw : selectables)
                    checkFalse(raw.processesSelection(), "JOIN does not support a function in the SELECT clause.");

                // Resolve the build table (t2).  It must exist and differ from the probe table (t1).
                String buildKs = joinRaw.joinTable.hasKeyspace() ? joinRaw.joinTable.getKeyspace() : keyspace();
                TableMetadata buildTable = Schema.instance.validateTable(buildKs, joinRaw.joinTable.getName());
                checkFalse(buildTable.id.equals(table.id), "JOIN requires two different tables.");

                // The ON clause references a table by its bare name, with no keyspace.  Two tables with the
                // same name (in different keyspaces) cannot be told apart, so reject the query.
                checkFalse(buildTable.name.equals(table.name),
                           "JOIN does not support two tables with the same name; the ON clause cannot tell the sides apart.");

                // Match the two ON-clause table references to the probe and build tables in either order.
                ColumnIdentifier probeCol;
                ColumnIdentifier buildCol;
                if (joinReferences(joinRaw.leftTable, table) && joinReferences(joinRaw.rightTable, buildTable))
                {
                    probeCol = joinRaw.leftColumn;
                    buildCol = joinRaw.rightColumn;
                }
                else if (joinReferences(joinRaw.leftTable, buildTable) && joinReferences(joinRaw.rightTable, table))
                {
                    probeCol = joinRaw.rightColumn;
                    buildCol = joinRaw.leftColumn;
                }
                else
                {
                    throw invalidRequest("The JOIN ON clause must reference the two joined tables, one on each side.");
                }

                ColumnMetadata probeKey = table.getColumn(probeCol);
                checkNotNull(probeKey, "Undefined column %s referenced in JOIN ON clause", probeCol);
                ColumnMetadata buildKey = buildTable.getColumn(buildCol);
                checkNotNull(buildKey, "Undefined column %s referenced in JOIN ON clause", buildCol);

                // The two ON columns must be the same CQL type, and that type must compare equal by bytes
                // (byte equality == value equality).  Otherwise the hash match would be wrong.
                checkTrue(probeKey.type.equals(buildKey.type),
                          "JOIN ON columns must have the same type; got %s and %s.",
                          probeKey.type.asCQL3Type(), buildKey.type.asCQL3Type());
                checkFalse(isNonByteCanonicalJoinType(probeKey.type),
                           "JOIN ON column type %s is not supported because equal values can have different byte encodings.",
                           probeKey.type.asCQL3Type());

                // A masked join key would hash the raw value on one side and the masked value on the other,
                // silently dropping every match.  Reject it rather than return a wrong answer.
                checkFalse(probeKey.isMasked() || buildKey.isMasked(), "JOIN does not support a masked join column.");

                // Build side: a standalone "SELECT * FROM t2", prepared, authorized, and materialized at
                // execution.  It ships every t2 column, so the build key is always present.
                Parameters buildParams = new Parameters(Collections.emptyList(),
                                                        Collections.emptyList(),
                                                        false,
                                                        true,
                                                        false);
                RawStatement buildRaw = new RawStatement(new QualifiedName(buildTable.keyspace, buildTable.name),
                                                         buildParams,
                                                         Collections.emptyList(),
                                                         WhereClause.empty(),
                                                         WhereClause.empty(),
                                                         null,
                                                         null,
                                                         StatementSource.INTERNAL,
                                                         SelectOptions.EMPTY,
                                                         null);
                buildRaw.setBindVariables(Collections.emptyList());
                SelectStatement buildSide = buildRaw.prepare(state, false);

                int buildKeyIndex = buildSide.getSelection().getResultSetIndex(buildKey);

                // The probe key must be in the probe row to drive the match.  If the user selected it, use
                // that index.  Otherwise rebuild the selection with the key as a non-serialized ordering
                // column (CASSANDRA-4911): it rides the row past the shipped columns and is not sent.
                int probeKeyIndex = selection.getResultSetIndex(probeKey);
                boolean probeKeySynthetic = false;
                if (probeKeyIndex < 0)
                {
                    selection = prepareSelection(table,
                                                 selectables,
                                                 variableSpecifications,
                                                 Collections.singleton(probeKey),
                                                 restrictions);
                    probeKeyIndex = selection.getResultSetIndex(probeKey);
                    probeKeySynthetic = true;
                }

                // Combined shape: the shipped probe columns then the shipped build columns.  Reject a
                // duplicate output name; the driver keys a row by column name and would collide.
                List<ColumnSpecification> combined = new ArrayList<>();
                combined.addAll(selection.getResultMetadata().requestNames());
                combined.addAll(buildSide.getResultMetadata().requestNames());
                Set<String> seenNames = new HashSet<>();
                for (ColumnSpecification cs : combined)
                    checkTrue(seenNames.add(cs.name.toString()),
                              "JOIN produces a duplicate column name '%s'; alias one side to disambiguate.",
                              cs.name);
                ResultSet.ResultMetadata combinedMetadata = new ResultSet.ResultMetadata(combined);

                joinSpec = new JoinSpec(buildSide, probeKey, buildKey, combinedMetadata, buildKeyIndex, probeKeyIndex, probeKeySynthetic,
                                        primitiveJoinKeyWidth(buildKey.type));
            }

            return new SelectStatement(table,
                                       variableSpecifications,
                                       parameters,
                                       selection,
                                       restrictions,
                                       isReversed,
                                       aggregationSpecFactory,
                                       orderingComparator,
                                       prepareLimit(variableSpecifications, limit, keyspace(), limitReceiver()),
                                       prepareLimit(variableSpecifications, perPartitionLimit, keyspace(), perPartitionLimitReceiver()),
                                       source,
                                       options,
                                       arenaOrdering,
                                       windowSpec,
                                       joinSpec);
        }

        /**
         * @return {@code true} if the ON-clause table reference {@code ref} names {@code table}.  The
         * reference is a bare identifier, so it is matched against the table name only.
         */
        private static boolean joinReferences(ColumnIdentifier ref, TableMetadata table)
        {
            return ref.toString().equals(table.name);
        }

        /**
         * @return {@code true} if two equal values of {@code type} can have different byte encodings.  A
         * broadcast hash JOIN matches on the serialized bytes, so such a type is rejected.  DECIMAL,
         * FLOAT, and DOUBLE all have this property (for example -0.0 and 0.0, or unnormalized decimals).
         *
         * <p>The check unwraps a reversed type (a DESC clustering column) and recurses into the subtypes
         * of a collection, tuple, or UDT.  This way a nested float, double, or decimal is rejected too,
         * for example {@code frozen<list<double>>} or a DESC double clustering key.</p>
         */
        private static boolean isNonByteCanonicalJoinType(AbstractType<?> type)
        {
            AbstractType<?> unwrapped = type.unwrap();
            if (unwrapped instanceof DecimalType || unwrapped instanceof FloatType || unwrapped instanceof DoubleType)
                return true;
            for (AbstractType<?> sub : unwrapped.subTypes())
                if (isNonByteCanonicalJoinType(sub))
                    return true;
            return false;
        }

        /**
         * @return the fixed serialized width, in bytes, of a join key that can take the primitive
         * long fast path, or {@code -1} when it cannot.  The fast path applies to a byte-canonical
         * type (the caller has already rejected the non-canonical ones, so equal bytes mean equal
         * values) whose values all serialize to a fixed width of 1..8 bytes: tinyint, smallint, int,
         * bigint, boolean, timestamp, date, time, and the like.  Every value of such a type has the
         * same width, so packing those bytes big-endian into a long is a collision-free bijection and
         * long equality is exactly byte equality.  Variable-width types (text, blob, varint, inet) and
         * wider fixed types (uuid, timeuuid: 16 bytes) return -1 and keep the ByteBuffer path.
         */
        static int primitiveJoinKeyWidth(AbstractType<?> type)
        {
            if (isNonByteCanonicalJoinType(type))
                return -1;
            int width = type.unwrap().valueLengthIfFixed();
            return (width >= 1 && width <= 8) ? width : -1;
        }

        /**
         * Merges the window ORDER BY into the query's ORDER BY key so the arena has exactly one sort
         * key.  When the query has no top-level ORDER BY, the window ORDER BY becomes the only key.
         * When it has one, that ORDER BY must match the window ORDER BY exactly: the same single
         * column and the same direction.  Any mismatch is rejected.
         */
        private List<Ordering> mergeWindowOrdering(List<Ordering> topLevel, Ordering windowOrdering)
        {
            if (topLevel.isEmpty())
                return Collections.singletonList(windowOrdering);

            // An ANN/topK top-level ORDER BY can never be the arena's single sort key.  Reject it
            // with the ANN-specific message here, before the generic exact-match check, so the user
            // sees why rather than a "does not match" message.
            for (Ordering o : topLevel)
                checkFalse(o.expression instanceof Ordering.Ann, "ROW_NUMBER does not support ANN/topK ordering.");

            checkTrue(topLevel.size() == 1
                      && topLevel.get(0).expression.getColumn().equals(windowOrdering.expression.getColumn())
                      && topLevel.get(0).direction == windowOrdering.direction,
                      "A top-level ORDER BY with ROW_NUMBER must match the window ORDER BY exactly " +
                      "(the same single column and direction).");
            return topLevel;
        }

        /**
         * Rejects every window shape the arena cannot rank.  ROW_NUMBER needs a single buffered
         * partition ordered by a non-clustering, arena-encodable column, with no feature that changes
         * the row set or the buffered shape.  Each rejection throws with its own message.  The
         * aggregate rejection lives at the call site, where the aggregation spec is known.
         */
        private void validateWindow(StatementRestrictions restrictions,
                                    Map<ColumnMetadata, Ordering> orderingColumns,
                                    WindowSpec windowSpec)
        {
            // Single-partition equality only.  A key range (including no WHERE), an IN on the
            // partition key, a secondary-index scan, or an ANN/topK query cannot define one buffered
            // partition to rank over.
            checkFalse(restrictions.isKeyRange(),
                       "ROW_NUMBER requires a single partition restricted by an equality on the full partition key.");
            checkFalse(restrictions.keyIsInRelation(),
                       "ROW_NUMBER does not support IN on the partition key; restrict a single partition with equality.");
            checkFalse(restrictions.usesSecondaryIndexing(),
                       "ROW_NUMBER does not support secondary index queries; restrict a single partition with equality.");
            checkFalse(restrictions.isTopK(),
                       "ROW_NUMBER does not support ANN/topK ordering.");

            // DISTINCT, GROUP BY, PER PARTITION LIMIT, and JSON each change the row set or the shape
            // the arena buffers, so the rank would be computed over the wrong rows.
            checkFalse(parameters.isDistinct, "ROW_NUMBER does not support DISTINCT.");
            checkTrue(parameters.groups.isEmpty(), "ROW_NUMBER does not support GROUP BY.");
            checkNull(perPartitionLimit, "ROW_NUMBER does not support PER PARTITION LIMIT.");
            checkFalse(parameters.isJson, "ROW_NUMBER does not support SELECT JSON.");

            // The window ORDER BY must be a non-clustering, non-key, arena-encodable column, matching
            // the phase-5 arena's non-clustering ORDER BY constraint.
            ColumnMetadata col = windowSpec.orderingColumn();
            checkFalse(col.isClusteringColumn() || col.isPartitionKey(),
                       "ROW_NUMBER OVER (ORDER BY ...) must order by a non-clustering, non-key column.");
            checkTrue(org.apache.cassandra.cql3.selection.arena.ArenaOrdering.canEncode(orderingColumns),
                      "ROW_NUMBER OVER (ORDER BY ...) must order by a column the arena can sort.");
        }

        /**
         * Determine whether an ORDER BY on a non-clustering column should route to the arena.
         * True only when: the arena aggregation flag is on, the query is single-partition
         * (partition key restricted by EQ so it is not a key range or IN), the ordering is not an
         * index/ANN ordering, at least one ordering column is not a clustering column, and every
         * ordering column is encodable.  When false, a non-clustering ORDER BY stays rejected by
         * the existing clustering-only validation.
         */
        private static boolean isArenaNonClusteringOrderBy(StatementRestrictions restrictions,
                                                           Map<ColumnMetadata, Ordering> orderingColumns)
        {
            if (orderingColumns.isEmpty())
                return false;

            if (!org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.getBoolean())
                return false;

            // Single partition only: EQ on the full partition key, not a range, IN, or index scan.
            if (restrictions.isKeyRange() || restrictions.keyIsInRelation()
                || restrictions.usesSecondaryIndexing() || restrictions.isTopK())
                return false;

            // ANN / index ordering is served by the existing path.
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return false;

            // Only route when a non-clustering column is ordered; pure clustering ORDER BY falls back.
            if (orderingColumns.keySet().stream().allMatch(ColumnMetadata::isClusteringColumn))
                return false;

            return org.apache.cassandra.cql3.selection.arena.ArenaOrdering.canEncode(orderingColumns);
        }

        private Set<ColumnMetadata> getResultSetOrdering(StatementRestrictions restrictions, Map<ColumnMetadata, Ordering> orderingColumns)
        {
            if (restrictions.keyIsInRelation() || orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return orderingColumns.keySet();
            return Collections.emptySet();
        }

        private Selection prepareSelection(TableMetadata table,
                                           List<Selectable> selectables,
                                           VariableSpecifications boundNames,
                                           Set<ColumnMetadata> resultSetOrderingColumns,
                                           StatementRestrictions restrictions)
        {
            boolean hasGroupBy = !parameters.groups.isEmpty();

            if (hasGroupBy)
                Guardrails.groupByEnabled.ensureEnabled(state);

            boolean isJson = parameters.isJson;
            boolean returnStaticContentOnPartitionWithNoRows = restrictions.returnStaticContentOnPartitionWithNoRows();

            if (selectables.isEmpty()) // wildcard query
            {
                return hasGroupBy || table.hasMaskedColumns()
                       ? Selection.wildcardWithGroupByOrMaskedColumns(table, boundNames, resultSetOrderingColumns, isJson, returnStaticContentOnPartitionWithNoRows)
                       : Selection.wildcard(table, isJson, returnStaticContentOnPartitionWithNoRows);
            }

            return Selection.fromSelectors(table,
                                           selectables,
                                           boundNames,
                                           resultSetOrderingColumns,
                                           restrictions.nonPKRestrictedColumns(false),
                                           hasGroupBy,
                                           isJson,
                                           returnStaticContentOnPartitionWithNoRows);
        }

        /**
         * Checks if the specified selectables select only partition key columns or static columns
         *
         * @param table the table metadata
         * @param selectables the selectables to check
         * @return {@code true} if the specified selectables select only partition key columns or static columns,
         * {@code false} otherwise.
         */
        private boolean selectOnlyStaticColumns(TableMetadata table, List<Selectable> selectables)
        {
            if (table.isStaticCompactTable())
                return false;

            if (!table.hasStaticColumns() || selectables.isEmpty())
                return false;

            return Selectable.selectColumns(selectables, (column) -> column.isStatic())
                    && !Selectable.selectColumns(selectables, (column) -> !column.isPartitionKey() && !column.isStatic());
        }

        /**
         * Returns the columns in the same order as given list used to order the data.
         * @return the columns in the same order as given list used to order the data.
         */
        private Map<ColumnMetadata, Ordering> getOrderingColumns(List<Ordering> orderings)
        {
            if (orderings.isEmpty())
                return Collections.emptyMap();

            Map<ColumnMetadata, Ordering> orderingColumns = new LinkedHashMap<>();
            for (Ordering ordering : orderings)
            {
                ColumnMetadata column = ordering.expression.getColumn();
                orderingColumns.put(column, ordering);
            }
            return orderingColumns;
        }

        private List<Ordering> getOrderings(TableMetadata table)
        {
            return parameters.orderings.stream()
                                       .map(o -> o.bind(table, bindVariables, table))
                                       .collect(Collectors.toList());
        }

        /**
         * Prepares the restrictions.
         *
         * @param metadata the column family meta data
         * @param boundNames the variable specifications
         * @param orderings the orderings
         * @param indexHints the index hints
         * @param selectsOnlyStaticColumns {@code true} if the query select only static columns, {@code false} otherwise.
         * @return the restrictions
         * @throws InvalidRequestException if a problem occurs while building the restrictions
         */
        private StatementRestrictions prepareRestrictions(ClientState state,
                                                          TableMetadata metadata,
                                                          VariableSpecifications boundNames,
                                                          List<Ordering> orderings,
                                                          IndexHints indexHints,
                                                          boolean selectsOnlyStaticColumns,
                                                          boolean forView) throws InvalidRequestException
        {
            return new StatementRestrictions(state,
                                             StatementType.SELECT,
                                             metadata,
                                             indexHints,
                                             whereClause,
                                             boundNames,
                                             orderings,
                                             metadata,
                                             selectsOnlyStaticColumns,
                                             parameters.allowFiltering || !requiresAllowFilteringIfNotSpecified(metadata, true),
                                             forView);
        }

        /** Returns a Term for the limit or null if no limit is set */
        private Term prepareLimit(VariableSpecifications boundNames, Term.Raw limit,
                                  String keyspace, ColumnSpecification limitReceiver) throws InvalidRequestException
        {
            if (limit == null)
                return null;

            Term prepLimit = limit.prepare(keyspace, limitReceiver);
            prepLimit.collectMarkerSpecification(boundNames, null);
            return prepLimit;
        }

        private static void verifyOrderingIsAllowed(StatementRestrictions restrictions, Map<ColumnMetadata, Ordering> orderingColumns) throws InvalidRequestException
        {
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return;
            checkFalse(restrictions.usesSecondaryIndexing(), "ORDER BY with 2ndary indexes is not supported, except for ANN queries.");
            checkFalse(restrictions.isKeyRange(), "ORDER BY is only supported when the partition key is restricted by an EQ or an IN.");
        }

        private static void validateDistinctSelection(TableMetadata metadata,
                                                      Selection selection,
                                                      StatementRestrictions restrictions)
                                                      throws InvalidRequestException
        {
            checkFalse(restrictions.hasClusteringColumnsRestrictions() ||
                       (restrictions.hasNonPrimaryKeyRestrictions() && !restrictions.nonPKRestrictedColumns(true).stream().allMatch(ColumnMetadata::isStatic)),
                       "SELECT DISTINCT with WHERE clause only supports restriction by partition key and/or static columns.");

            Collection<ColumnMetadata> requestedColumns = selection.getColumns();
            for (ColumnMetadata def : requestedColumns)
                checkFalse(!def.isPartitionKey() && !def.isStatic(),
                           "SELECT DISTINCT queries must only request partition key columns and/or static columns (not %s)",
                           def.name);

            // If it's a key range, we require that all partition key columns are selected so we don't have to bother
            // with post-query grouping.
            if (!restrictions.isKeyRange())
                return;

            for (ColumnMetadata def : metadata.partitionKeyColumns())
                checkTrue(requestedColumns.contains(def),
                          "SELECT DISTINCT queries must request all the partition key columns (missing %s)", def.name);
        }

        /**
         * Creates the {@code AggregationSpecification.Factory} used to make the aggregates.
         *
         * @param metadata the table metadata
         * @param selection the selection
         * @param restrictions the restrictions
         * @param isDistinct <code>true</code> if the query is a DISTINCT one. 
         * @return the {@code AggregationSpecification.Factory} used to make the aggregates
         */
        private AggregationSpecification.Factory getAggregationSpecFactory(TableMetadata metadata,
                                                                           VariableSpecifications boundNames,
                                                                           Selection selection,
                                                                           StatementRestrictions restrictions,
                                                                           boolean isDistinct)
        {
            if (parameters.groups.isEmpty())
                return selection.isAggregate() ? AggregationSpecification.AGGREGATE_EVERYTHING_FACTORY
                                               : null;

            int clusteringPrefixSize = 0;

            Iterator<ColumnMetadata> pkColumns = metadata.primaryKeyColumns().iterator();
            List<ColumnMetadata> columns = null;
            Selector.Factory selectorFactory = null;
            for (Selectable.Raw raw : parameters.groups)
            {
                Selectable selectable = raw.prepare(metadata);
                ColumnMetadata def = null;

                // For GROUP BY we only allow column names or functions at the higher level.
                if (selectable instanceof WithFunction)
                {
                    WithFunction withFunction = (WithFunction) selectable;
                    validateGroupByFunction(withFunction);
                    columns = new ArrayList<ColumnMetadata>();
                    selectorFactory = selectable.newSelectorFactory(metadata, null, columns, boundNames);
                    checkFalse(columns.isEmpty(), "GROUP BY functions must have one clustering column name as parameter");
                    if (columns.size() > 1)
                        throw invalidRequest("GROUP BY functions accept only one clustering column as parameter, got: %s",
                                             columns.stream().map(c -> c.name.toCQLString()).collect(Collectors.joining(",")));

                    def = columns.get(0);
                    checkTrue(def.isClusteringColumn(),
                              "Group by functions are only supported on clustering columns, got %s", def.name);
                }
                else if (selectable instanceof Selectable.CaseExpression)
                {
                    // A CASE expression is not a column, so reject it here with a clear message rather
                    // than letting the column cast below fail.
                    throw invalidRequest("CASE expressions are not supported in the GROUP BY clause.");
                }
                else
                {
                    def = (ColumnMetadata) selectable;
                    checkTrue(def.isPartitionKey() || def.isClusteringColumn(),
                              "Group by is currently only supported on the columns of the PRIMARY KEY, got %s", def.name);
                    checkNull(selectorFactory, "Functions are only supported on the last element of the GROUP BY clause");
                }

                while (true)
                {
                    checkTrue(pkColumns.hasNext(),
                              "Group by currently only support groups of columns following their declared order in the PRIMARY KEY");

                    ColumnMetadata pkColumn = pkColumns.next();

                    if (pkColumn.isClusteringColumn())
                        clusteringPrefixSize++;

                    // As we do not support grouping on only part of the partition key, we only need to know
                    // which clustering columns need to be used to build the groups
                    if (pkColumn.equals(def))
                        break;

                    checkTrue(restrictions.isColumnRestrictedByEq(pkColumn),
                              "Group by currently only support groups of columns following their declared order in the PRIMARY KEY");
                }
            }

            checkFalse(pkColumns.hasNext() && pkColumns.next().isPartitionKey(),
                       "Group by is not supported on only a part of the partition key");

            checkFalse(clusteringPrefixSize > 0 && isDistinct,
                       "Grouping on clustering columns is not allowed for SELECT DISTINCT queries");

            return selectorFactory == null ? AggregationSpecification.aggregatePkPrefixFactory(metadata.comparator, clusteringPrefixSize)
                                           : AggregationSpecification.aggregatePkPrefixFactoryWithSelector(metadata.comparator,
                                                                                                           clusteringPrefixSize,
                                                                                                           selectorFactory,
                                                                                                           columns);
        }

        /**
         * Checks that the function used is a valid one for the GROUP BY clause.
         *
         * @param withFunction the {@code Selectable} from which the function must be retrieved.
         * @return the monotonic scalar function that must be used for determining the groups.
         */
        private void validateGroupByFunction(WithFunction withFunction)
        {
            Function f = withFunction.function;
            checkFalse(f.isAggregate(), "Aggregate functions are not supported within the GROUP BY clause, got: %s", f.name());
        }

        private ColumnComparator<List<byte[]>> getOrderingComparator(Selection selection,
                                                                     StatementRestrictions restrictions,
                                                                     Map<ColumnMetadata, Ordering> orderingColumns) throws InvalidRequestException
        {
            for (Map.Entry<ColumnMetadata, Ordering> e : orderingColumns.entrySet())
            {
                if (e.getValue().expression.hasNonClusteredOrdering())
                {
                    Preconditions.checkState(orderingColumns.size() == 1);
                    return new IndexColumnComparator(e.getValue().expression.toRestriction(), selection.getOrderingIndex(e.getKey()));
                }
            }

            if (!restrictions.keyIsInRelation())
                return null;

            List<Integer> idToSort = new ArrayList<>(orderingColumns.size());
            List<AbstractType<?>> sorters = new ArrayList<>(orderingColumns.size());

            for (ColumnMetadata orderingColumn : orderingColumns.keySet())
            {
                idToSort.add(selection.getOrderingIndex(orderingColumn));
                sorters.add(orderingColumn.type);
            }
            return idToSort.size() == 1 ? new SingleColumnComparator(idToSort.get(0), sorters.get(0))
                    : new CompositeComparator(sorters, idToSort);
        }

        private boolean isReversed(TableMetadata table, Map<ColumnMetadata, Ordering> orderingColumns, StatementRestrictions restrictions) throws InvalidRequestException
        {
            if (orderingColumns.values().stream().anyMatch(o -> o.expression.hasNonClusteredOrdering()))
                return false;
            Boolean[] reversedMap = new Boolean[table.clusteringColumns().size()];
            int i = 0;
            for (Map.Entry<ColumnMetadata, Ordering> entry : orderingColumns.entrySet())
            {
                ColumnMetadata def = entry.getKey();
                Ordering ordering = entry.getValue();
                boolean reversed = ordering.direction == Ordering.Direction.DESC;

                checkTrue(def.isClusteringColumn(),
                          "Order by is currently only supported on the clustered columns of the PRIMARY KEY, got %s", def.name);

                while (i != def.position())
                {
                    checkTrue(restrictions.isColumnRestrictedByEq(table.clusteringColumns().get(i++)),
                              "Order by currently only supports the ordering of columns following their declared order in the PRIMARY KEY");
                }
                i++;
                reversedMap[def.position()] = (reversed != def.isReversedType());
            }

            // Check that all boolean in reversedMap, if set, agrees
            Boolean isReversed = null;
            for (Boolean b : reversedMap)
            {
                // Column on which order is specified can be in any order
                if (b == null)
                    continue;

                if (isReversed == null)
                {
                    isReversed = b;
                    continue;
                }
                checkTrue(isReversed.equals(b), "Unsupported order by relation");
            }
            assert isReversed != null;
            return isReversed;
        }

        /** If ALLOW FILTERING was not specified, this verifies that it is not needed */
        private void checkNeedsFiltering(TableMetadata table, StatementRestrictions restrictions) throws InvalidRequestException
        {
            // non-key-range non-indexed queries cannot involve filtering underneath
            if (!parameters.allowFiltering && isForPartitionRange(restrictions))
            {
                // We will potentially filter data if the row filter is not the identity and there isn't any index group
                // supporting all the expressions in the filter.
                if (requiresAllowFilteringIfNotSpecified(table, true))
                    checkFalse(restrictions.needFiltering(table), StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE);
            }
        }

        private ColumnSpecification limitReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[limit]", true), Int32Type.instance);
        }

        private ColumnSpecification perPartitionLimitReceiver()
        {
            return new ColumnSpecification(keyspace(), name(), new ColumnIdentifier("[per_partition_limit]", true), Int32Type.instance);
        }

        @Override
        public String toString()
        {
            return MoreObjects.toStringHelper(this)
                              .add("name", qualifiedName)
                              .add("selectClause", selectClause)
                              .add("whereClause", whereClause)
                              .add("isDistinct", parameters.isDistinct)
                              .toString();
        }
    }

    public static class Parameters
    {
        // Public because CASSANDRA-9858
        public final List<Ordering.Raw> orderings;
        public final List<Selectable.Raw> groups;
        public final boolean isDistinct;
        public final boolean allowFiltering;
        public final boolean isJson;
        public final String refName;

        public Parameters(List<Ordering.Raw> orderings,
                          List<Selectable.Raw> groups,
                          boolean isDistinct,
                          boolean allowFiltering,
                          boolean isJson)
        {
            this(orderings, groups, isDistinct, allowFiltering, isJson, null);
        }

        public Parameters(List<Ordering.Raw> orderings,
                          List<Selectable.Raw> groups,
                          boolean isDistinct,
                          boolean allowFiltering,
                          boolean isJson,
                          String refName)
        {
            this.orderings = orderings;
            this.groups = groups;
            this.isDistinct = isDistinct;
            this.allowFiltering = allowFiltering;
            this.isJson = isJson;
            this.refName = refName;
        }
    }

    private static abstract class ColumnComparator<T> implements Comparator<T>
    {
        protected final int compare(AbstractType<?> type, byte[] aValue, byte[] bValue)
        {
            if (aValue == null)
                return bValue == null ? 0 : -1;

            return bValue == null ? 1 : type.compare(aValue, ByteArrayAccessor.instance, bValue, ByteArrayAccessor.instance);
        }

        public ColumnComparator<T> reverse()
        {
            return new ReversedColumnComparator<>(this);
        }

        /**
         * @return true if ordering is performed by index
         */
        public boolean indexOrdering()
        {
            return false;
        }

        /**
         * Produces a prepared {@link ColumnComparator} for current table and query-options
         */
        public Comparator<T> prepareFor(TableMetadata table, RowFilter rowFilter, QueryOptions options)
        {
            return this;
        }
    }

    private static class ReversedColumnComparator<T> extends ColumnComparator<T>
    {
        private final ColumnComparator<T> wrapped;

        public ReversedColumnComparator(ColumnComparator<T> wrapped)
        {
            this.wrapped = wrapped;
        }

        @Override
        public int compare(T o1, T o2)
        {
            return wrapped.compare(o2, o1);
        }
    }

    /**
     * Used in orderResults(...) method when single 'ORDER BY' condition where given
     */
    private static class SingleColumnComparator extends ColumnComparator<List<byte[]>>
    {
        private final int index;
        private final AbstractType<?> comparator;

        public SingleColumnComparator(int columnIndex, AbstractType<?> orderer)
        {
            index = columnIndex;
            comparator = orderer;
        }

        public int compare(List<byte[]> a, List<byte[]> b)
        {
            return compare(comparator, a.get(index), b.get(index));
        }
    }

    private static class IndexColumnComparator extends ColumnComparator<List<byte[]>>
    {
        private final SingleRestriction restriction;
        private final int columnIndex;

        public IndexColumnComparator(SingleRestriction restriction, int columnIndex)
        {
            this.restriction = restriction;
            this.columnIndex = columnIndex;
        }

        @Override
        public boolean indexOrdering()
        {
            return true;
        }

        @Override
        public Comparator<List<byte[]>> prepareFor(TableMetadata table, RowFilter rowFilter, QueryOptions options)
        {
            if (table.indexes.isEmpty() || rowFilter.isEmpty())
                return this;

            Index.QueryPlan indexQueryPlan = Keyspace.openAndGetStore(table).indexManager.getBestIndexQueryPlanFor(rowFilter);

            // TODO: Do we care about indexing hints here?
            Index index = restriction.findSupportingIndex(indexQueryPlan.getIndexes(), IndexHints.NONE);
            assert index != null;
            Comparator<ByteBuffer> comparator = index.getPostQueryOrdering(restriction, options);
            return (a, b) -> {
                byte[] aVal = a.get(columnIndex);
                byte[] bVal = b.get(columnIndex);
                if (aVal == null)
                    return bVal == null ? 0 : -1;
                if (bVal == null)
                    return 1;
                return comparator.compare(ByteBuffer.wrap(aVal), ByteBuffer.wrap(bVal));
            };
        }

        @Override
        public int compare(List<byte[]> o1, List<byte[]> o2)
        {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Used in orderResults(...) method when multiple 'ORDER BY' conditions where given
     */
    private static class CompositeComparator extends ColumnComparator<List<byte[]>>
    {
        private final List<AbstractType<?>> orderTypes;
        private final List<Integer> positions;

        private CompositeComparator(List<AbstractType<?>> orderTypes, List<Integer> positions)
        {
            this.orderTypes = orderTypes;
            this.positions = positions;
        }

        public int compare(List<byte[]> a, List<byte[]> b)
        {
            for (int i = 0; i < positions.size(); i++)
            {
                AbstractType<?> type = orderTypes.get(i);
                int columnPos = positions.get(i);

                int comparison = compare(type, a.get(columnPos), b.get(columnPos));

                if (comparison != 0)
                    return comparison;
            }

            return 0;
        }
    }
    
    @Override
    public String toString()
    {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
    }

    private String loggableTokens(QueryOptions options, ClientState state)
    {
        if (isPartitionRangeQuery())
        {
            AbstractBounds<PartitionPosition> bounds = restrictions.getPartitionKeyBounds(options);
            return "token range: " + (bounds.inclusiveLeft() ? '[' : '(') +
                   bounds.left.getToken().toString() + ", " +
                   bounds.right.getToken().toString() +
                   (bounds.inclusiveRight() ? ']' : ')');
        }
        else
        {
            Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
            if (keys.size() == 1)
            {
                return "token: " + table.partitioner.getToken(Iterables.getOnlyElement(keys)).toString();
            }
            else
            {
                StringBuilder sb = new StringBuilder("tokens: [");
                boolean isFirst = true;
                for (ByteBuffer key : keys)
                {
                    if (!isFirst) sb.append(", ");
                    sb.append(table.partitioner.getToken(key).toString());
                    isFirst = false;
                }
                return sb.append(']').toString();
            }
        }
    }

    public String asCQL(QueryOptions options, ClientState state)
    {
        ColumnFilter columnFilter = selection.newSelectors(options).getColumnFilter();
        CqlBuilder builder = new CqlBuilder();

        builder.append("SELECT ").append(queriedColumns().toCQLString());
        builder.append(" FROM ").append(table.keyspace).append('.').append(table.name);
        if (isPartitionRangeQuery())
        {
            // partition range
            ClusteringIndexFilter clusteringIndexFilter = makeClusteringIndexFilter(options, state, columnFilter);
            if (clusteringIndexFilter == null)
                return "EMPTY";

            RowFilter rowFilter = getRowFilter(options, state);

            // The LIMIT provided by the user is the number of CQL row he wants returned.
            // We want to have getRangeSlice to count the number of columns, not the number of keys.
            AbstractBounds<PartitionPosition> keyBounds = restrictions.getPartitionKeyBounds(options);
            if (keyBounds == null)
                return "EMPTY";

            DataRange dataRange = new DataRange(keyBounds, clusteringIndexFilter);

            if (!dataRange.isUnrestricted(table) || !rowFilter.isEmpty())
            {
                builder.append(" WHERE ");
                // We put the row filter first because the data range can end by "ORDER BY"
                if (!rowFilter.isEmpty())
                {
                    builder.append(rowFilter);
                    if (!dataRange.isUnrestricted(table))
                        builder.append(" AND ");
                }
                if (!dataRange.isUnrestricted(table))
                    builder.append(dataRange.toCQLString(table, rowFilter));
            }
        }
        else
        {
            // single partition
            Collection<ByteBuffer> keys = restrictions.getPartitionKeys(options, state);
            if (keys.isEmpty())
                return "EMPTY";
            ClusteringIndexFilter filter = makeClusteringIndexFilter(options, state, columnFilter);
            if (filter == null)
                return "EMPTY";

            builder.append(" WHERE ");


            boolean compoundPk = table.partitionKeyColumns().size() > 1;
            if (compoundPk) builder.append('(');
            builder.append(ColumnMetadata.toCQLString(table.partitionKeyColumns()));
            if (compoundPk) builder.append(')');
            if (keys.size() == 1)
            {
                builder.append(" = ");
                if (compoundPk) builder.append('(');
                DataRange.appendKeyString(builder, table.partitionKeyType, Iterables.getOnlyElement(keys));
                if (compoundPk) builder.append(')');
            }
            else
            {
                builder.append(" IN (");
                boolean first = true;
                for (ByteBuffer key : keys)
                {
                    if (!first)
                        builder.append(", ");

                    if (compoundPk) builder.append('(');
                    DataRange.appendKeyString(builder, table.partitionKeyType, key);
                    if (compoundPk) builder.append(')');
                    first = false;
                }

                builder.append(')');
            }

            RowFilter rowFilter = getRowFilter(options, state);
            if (!rowFilter.isEmpty())
                builder.append(" AND ").append(rowFilter);

            String filterString = filter.toCQLString(table, rowFilter);
            if (!filterString.isEmpty())
                builder.append(" AND ").append(filterString);
        }

        DataLimits limits = getDataLimits(getLimit(options), getPerPartitionLimit(options), options.getPageSize(), getAggregationSpec(options));
        if (limits != DataLimits.NONE)
            builder.append(' ').append(limits);
        return builder.toString();
    }
}
