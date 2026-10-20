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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;

import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.cassandra.cql3.CQLFragmentParser;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.CqlParser;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.selection.Selectable;
import org.apache.cassandra.cql3.tree.AstBuilder;
import org.apache.cassandra.cql3.tree.Expression;
import org.apache.cassandra.cql3.tree.SelectAst;
import org.apache.cassandra.cql3.tree.Statement;
import org.apache.cassandra.cql3.tree.UnsupportedAstException;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.flight.ArrowTypeMapping.PartialState;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.flight.FlightSqlContract.TYPE_NAME;

/**
 * A bulk read statement checked against the v1 supported-statement rules (section 8 of the integration
 * guide), with its result and parameter schemas.  It is parsed through the {@code cql3.tree} front end.
 * Every statement the v1 rules do not allow is rejected here with reason {@code unsupported}, so the read
 * never meets a shape it cannot serve and never falls back to another read path.
 */
public final class BulkReadStatement
{
    public enum OutputKind { COLUMN, TOKEN, WRITETIME, TTL, AGGREGATE }

    /** One column of the result. */
    public static final class Output
    {
        public final OutputKind kind;
        public final String name;
        /** The column read, or null for token(...) and count(*). */
        public final ColumnMetadata column;
        /** The partial state, for an aggregate output. */
        public final PartialState state;

        Output(OutputKind kind, String name, ColumnMetadata column, PartialState state)
        {
            this.kind = kind;
            this.name = name;
            this.column = column;
            this.state = state;
        }
    }

    public enum ParameterRole { RANGE_START, RANGE_END, FILTER, LIMIT, PER_PARTITION_LIMIT }

    /** One bind marker, in marker order. */
    public static final class Parameter
    {
        public final int ordinal;
        public final String name;
        public final AbstractType<?> type;
        public final ParameterRole role;

        Parameter(int ordinal, String name, AbstractType<?> type, ParameterRole role)
        {
            this.ordinal = ordinal;
            this.name = name;
            this.type = type;
            this.role = role;
        }
    }

    public final String sql;
    public final TableMetadata table;
    public final List<Output> outputs;
    public final List<Parameter> parameters;
    /** The WHERE predicates other than the two token bounds. */
    public final List<Expression> filters;
    public final List<ColumnMetadata> groupBy;
    public final Expression rangeStart;
    public final Expression rangeEnd;
    public final Expression limit;
    public final Expression perPartitionLimit;
    private final Schema resultSchema;
    private final Schema parameterSchema;

    private BulkReadStatement(String sql, TableMetadata table, List<Output> outputs, List<Parameter> parameters,
                              List<Expression> filters, List<ColumnMetadata> groupBy, Expression rangeStart,
                              Expression rangeEnd, Expression limit, Expression perPartitionLimit)
    {
        this.sql = sql;
        this.table = table;
        this.outputs = Collections.unmodifiableList(outputs);
        this.parameters = Collections.unmodifiableList(parameters);
        this.filters = Collections.unmodifiableList(filters);
        this.groupBy = Collections.unmodifiableList(groupBy);
        this.rangeStart = rangeStart;
        this.rangeEnd = rangeEnd;
        this.limit = limit;
        this.perPartitionLimit = perPartitionLimit;
        this.resultSchema = buildResultSchema();
        this.parameterSchema = buildParameterSchema();
    }

    public boolean isAggregate()
    {
        return outputs.stream().anyMatch(o -> o.kind == OutputKind.AGGREGATE);
    }

    /** The result schema: the same for the prepare result, GetFlightInfo, GetSchema and the stream. */
    public Schema resultSchema()
    {
        return resultSchema;
    }

    /** One field per bind marker, in marker order. */
    public Schema parameterSchema()
    {
        return parameterSchema;
    }

    /** Parses the statement into its AST; a statement the front end cannot build is unsupported. */
    public static SelectAst parse(String sql)
    {
        Statement statement;
        try
        {
            CqlParser.QueryContext ctx = CQLFragmentParser.parseAnyUnhandled(CqlParser::query, sql);
            statement = AstBuilder.build(ctx);
        }
        catch (UnsupportedAstException e)
        {
            throw BulkReadException.unsupported("Unsupported statement: " + e.getMessage());
        }
        catch (RuntimeException e)
        {
            // The grammar has no OR, so an OR fails here, like any other text the parser does not accept.
            throw BulkReadException.unsupported("Unsupported statement: " + e.getMessage());
        }
        if (!(statement instanceof SelectAst))
            throw BulkReadException.unsupported("Only SELECT is supported");
        return (SelectAst) statement;
    }

    /** The table named in the FROM clause; the statement must name the keyspace. */
    public static QualifiedName tableName(SelectAst ast)
    {
        QualifiedName name = ((org.apache.cassandra.cql3.tree.FromRelation.TableRef) ast.from).tableName;
        if (!name.hasKeyspace())
            throw BulkReadException.unsupported("The table must be qualified with its keyspace");
        return name;
    }

    /**
     * Checks a parsed statement against the v1 rules and resolves it against its table.
     *
     * @param tables finds a table by keyspace and name, or returns null
     */
    public static BulkReadStatement analyze(String sql, SelectAst ast, BiFunction<String, String, TableMetadata> tables)
    {
        QualifiedName name = tableName(ast);
        TableMetadata table = tables.apply(name.getKeyspace(), name.getName());
        if (table == null)
            throw BulkReadException.unsupported("Table " + name + " does not exist");
        if (table.isView())
            throw BulkReadException.unsupported("Materialized views are not supported");
        if (table.isVirtual())
            throw BulkReadException.unsupported("Virtual tables are not read by bulk reads");
        if (!(table.partitioner instanceof Murmur3Partitioner))
            throw BulkReadException.unsupported("Only tables with Murmur3Partitioner are supported");
        if (ast.isDistinct)
            throw BulkReadException.unsupported("DISTINCT is not supported");
        if (ast.isJson)
            throw BulkReadException.unsupported("SELECT JSON is not supported");
        if (ast.orderBy != null)
            throw BulkReadException.unsupported("ORDER BY is not supported in contract v1; sort in the client");

        List<Output> outputs = outputs(ast, table);
        List<ColumnMetadata> groupBy = groupBy(ast, table, outputs);

        Map<Integer, Parameter> parameters = new java.util.TreeMap<>();
        List<Expression> filters = new ArrayList<>();
        Expression rangeStart = null;
        Expression rangeEnd = null;
        AbstractType<?> tokenType = table.partitioner.getTokenValidator();
        if (ast.where != null)
        {
            for (Expression predicate : ast.where.predicates)
            {
                if (predicate instanceof Expression.Comparison && ((Expression.Comparison) predicate).left instanceof Expression.TokenExpr)
                {
                    Expression.Comparison bound = (Expression.Comparison) predicate;
                    checkTokenColumns(table, (Expression.TokenExpr) bound.left);
                    if (bound.operator == Expression.Comparison.Operator.GT && rangeStart == null)
                    {
                        rangeStart = value(bound.right, "range_start", tokenType, ParameterRole.RANGE_START, parameters);
                        continue;
                    }
                    if (bound.operator == Expression.Comparison.Operator.LTE && rangeEnd == null)
                    {
                        rangeEnd = value(bound.right, "range_end", tokenType, ParameterRole.RANGE_END, parameters);
                        continue;
                    }
                    throw BulkReadException.unsupported("The token bounds must be token(...) > ? AND token(...) <= ?, once each");
                }
                filters.add(filter(table, predicate, parameters));
            }
        }
        if (rangeStart == null || rangeEnd == null)
            throw BulkReadException.unsupported("The statement must restrict token(...) > ? AND token(...) <= ? to the split's bounds");

        Expression limit = ast.limit == null ? null : value(ast.limit, "limit", Int32Type.instance, ParameterRole.LIMIT, parameters);
        Expression perPartitionLimit = ast.perPartitionLimit == null ? null
                                     : value(ast.perPartitionLimit, "per_partition_limit", Int32Type.instance, ParameterRole.PER_PARTITION_LIMIT, parameters);

        List<Parameter> ordered = new ArrayList<>(parameters.values());
        for (int i = 0; i < ordered.size(); i++)
            if (ordered.get(i).ordinal != i)
                throw BulkReadException.unsupported("Bind marker " + i + " is not in a supported position");
        return new BulkReadStatement(sql, table, outputs, ordered, filters, groupBy, rangeStart, rangeEnd, limit, perPartitionLimit);
    }

    private static void checkTokenColumns(TableMetadata table, Expression.TokenExpr token)
    {
        List<ColumnMetadata> partitionKey = table.partitionKeyColumns();
        if (token.partitionKeys.size() != partitionKey.size())
            throw BulkReadException.unsupported("token(...) must name the partition key columns in order");
        for (int i = 0; i < partitionKey.size(); i++)
        {
            Expression e = token.partitionKeys.get(i);
            if (!(e instanceof Expression.ColumnRef) || !((Expression.ColumnRef) e).name.getName().equals(partitionKey.get(i).name.toString()))
                throw BulkReadException.unsupported("token(...) must name the partition key columns in order");
        }
    }

    private static List<Output> outputs(SelectAst ast, TableMetadata table)
    {
        List<Output> outputs = new ArrayList<>();
        if (ast.selectItems.isEmpty())
        {
            Iterator<ColumnMetadata> columns = table.allColumnsInSelectOrder();
            while (columns.hasNext())
            {
                ColumnMetadata column = columns.next();
                outputs.add(new Output(OutputKind.COLUMN, column.name.toString(), column, null));
            }
            return outputs;
        }

        Set<String> names = new HashSet<>();
        for (SelectAst.SelectItemAst item : ast.selectItems)
        {
            String alias = item.alias == null ? null : item.alias.toString();
            for (Output output : output(item.expression, alias, table))
            {
                if (!names.add(output.name))
                    throw BulkReadException.unsupported("Duplicate result column name " + output.name + "; use an alias");
                outputs.add(output);
            }
        }
        return outputs;
    }

    private static final String SELECTORS = "only columns, token(...), WRITETIME, TTL, count, sum, min, max and avg are supported";

    private static List<Output> output(Expression e, String alias, TableMetadata table)
    {
        if (e instanceof Expression.ColumnRef && ((Expression.ColumnRef) e).getCarriedRaw() instanceof Selectable.RawIdentifier)
        {
            ColumnMetadata column = column(table, e);
            return List.of(new Output(OutputKind.COLUMN, alias == null ? column.name.toString() : alias, column, null));
        }
        if (!(e instanceof Expression.FunctionCall))
            throw BulkReadException.unsupported("Unsupported selector: " + SELECTORS);

        Expression.FunctionCall call = (Expression.FunctionCall) e;
        String function = call.functionName.getName();
        String keyspace = call.functionName.getKeyspace();
        if (keyspace != null && !keyspace.equals("system"))
            throw BulkReadException.unsupported("User functions are not supported: " + keyspace + '.' + function);
        List<ColumnMetadata> args = new ArrayList<>();
        for (Expression arg : call.arguments)
            args.add(column(table, arg));

        switch (function)
        {
            case "token":
                if (!args.equals(table.partitionKeyColumns()))
                    throw BulkReadException.unsupported("token(...) must name the partition key columns in order");
                return List.of(new Output(OutputKind.TOKEN, alias != null ? alias : "system.token(" + names(args) + ')', null, null));
            case "writetime":
            case "ttl":
            {
                ColumnMetadata column = args.get(0);
                if (column.isPrimaryKeyColumn())
                    throw BulkReadException.unsupported("WRITETIME and TTL are not allowed on primary key columns");
                OutputKind kind = function.equals("ttl") ? OutputKind.TTL : OutputKind.WRITETIME;
                return List.of(new Output(kind, alias != null ? alias : function + '(' + column.name + ')', column, null));
            }
            case "count":
            case "sum":
            case "min":
            case "max":
            case "avg":
                return aggregate(function, call.isCountStar, args, alias);
            default:
                throw BulkReadException.unsupported("Unsupported selector " + function + "(...): " + SELECTORS);
        }
    }

    private static String names(List<ColumnMetadata> columns)
    {
        StringBuilder sb = new StringBuilder();
        for (ColumnMetadata c : columns)
            sb.append(sb.length() == 0 ? "" : ", ").append(c.name);
        return sb.toString();
    }

    private static List<Output> aggregate(String function, boolean countStar, List<ColumnMetadata> args, String alias)
    {
        if (alias == null)
            throw BulkReadException.unsupported("Every aggregate needs an alias: " + function + "(...)");
        if (countStar ? !args.isEmpty() : args.size() != 1)
            throw BulkReadException.unsupported("An aggregate must take one column: " + function + "(...)");
        ColumnMetadata column = countStar ? null : args.get(0);
        switch (function)
        {
            case "count":
                return List.of(new Output(OutputKind.AGGREGATE, alias, column, PartialState.COUNT));
            case "sum":
                checkSum(column);
                return List.of(new Output(OutputKind.AGGREGATE, alias, column, PartialState.SUM));
            case "min":
                return List.of(new Output(OutputKind.AGGREGATE, alias, column, PartialState.MIN));
            case "max":
                return List.of(new Output(OutputKind.AGGREGATE, alias, column, PartialState.MAX));
            default:
                checkSum(column);
                return List.of(new Output(OutputKind.AGGREGATE, alias + "_sum", column, PartialState.AVG_SUM),
                               new Output(OutputKind.AGGREGATE, alias + "_count", column, PartialState.AVG_COUNT));
        }
    }

    private static void checkSum(ColumnMetadata column)
    {
        try
        {
            ArrowTypeMapping.partialStateField("check", PartialState.SUM, column.type);
        }
        catch (UnsupportedArrowTypeException e)
        {
            throw BulkReadException.unsupported(e.getMessage());
        }
    }

    private static List<ColumnMetadata> groupBy(SelectAst ast, TableMetadata table, List<Output> outputs)
    {
        boolean aggregate = outputs.stream().anyMatch(o -> o.kind == OutputKind.AGGREGATE);
        List<ColumnMetadata> groupBy = new ArrayList<>();
        if (ast.groupBy != null)
        {
            if (!aggregate)
                throw BulkReadException.unsupported("GROUP BY needs at least one aggregate");
            for (Expression key : ast.groupBy.groupingKeys)
                groupBy.add(column(table, key));
        }
        if (aggregate)
            for (Output o : outputs)
                if (o.kind != OutputKind.AGGREGATE && (o.kind != OutputKind.COLUMN || !groupBy.contains(o.column)))
                    throw BulkReadException.unsupported("With aggregates, every other selected column must be in GROUP BY: " + o.name);
        return groupBy;
    }

    private static ColumnMetadata column(TableMetadata table, Expression e)
    {
        if (!(e instanceof Expression.ColumnRef))
            throw BulkReadException.unsupported("Expected a column, got " + e.getClass().getSimpleName());
        String name = ((Expression.ColumnRef) e).name.getName();
        ColumnMetadata column = table.getColumn(ColumnIdentifier.getInterned(name, true));
        if (column == null)
            throw BulkReadException.unsupported("Undefined column " + name);
        return column;
    }

    private static Expression filter(TableMetadata table, Expression predicate, Map<Integer, Parameter> parameters)
    {
        if (predicate instanceof Expression.CustomIndexExpr)
            throw BulkReadException.unsupported("Custom index expressions are not supported; bulk reads do not use indexes");
        if (predicate instanceof Expression.Comparison)
        {
            Expression.Comparison c = (Expression.Comparison) predicate;
            if (c.left instanceof Expression.ElementAccess)
            {
                Expression.ElementAccess access = (Expression.ElementAccess) c.left;
                ColumnMetadata column = column(table, access.base);
                if (!(column.type instanceof MapType) || c.operator != Expression.Comparison.Operator.EQ)
                    throw BulkReadException.unsupported("Only map element equality, m[key] = value, is supported");
                MapType<?, ?> map = (MapType<?, ?>) column.type;
                value(access.index, column.name + "_key", map.getKeysType(), ParameterRole.FILTER, parameters);
                value(c.right, column.name.toString(), map.getValuesType(), ParameterRole.FILTER, parameters);
                return predicate;
            }
            ColumnMetadata column = column(table, c.left);
            if (c.operator == Expression.Comparison.Operator.NEQ)
                throw BulkReadException.unsupported("!= is not supported");
            if (c.operator != Expression.Comparison.Operator.EQ
                && (column.type.unwrap() instanceof DurationType || column.type.isMultiCell()))
                throw BulkReadException.unsupported("Slices are not supported on " + column.name);
            value(c.right, column.name.toString(), column.type, ParameterRole.FILTER, parameters);
            return predicate;
        }
        if (predicate instanceof Expression.InExpr)
        {
            Expression.InExpr in = (Expression.InExpr) predicate;
            ColumnMetadata column = column(table, in.left);
            if (column.type.isMultiCell())
                throw BulkReadException.unsupported("IN is not supported on non-frozen collection " + column.name);
            for (Expression v : in.values)
                value(v, column.name.toString(), column.type, ParameterRole.FILTER, parameters);
            return predicate;
        }
        if (predicate instanceof Expression.ContainsExpr)
        {
            Expression.ContainsExpr contains = (Expression.ContainsExpr) predicate;
            ColumnMetadata column = column(table, contains.collection);
            AbstractType<?> type = column.type.unwrap();
            AbstractType<?> element;
            if (contains.isKey)
            {
                if (!(type instanceof MapType))
                    throw BulkReadException.unsupported("CONTAINS KEY needs a map column");
                element = ((MapType<?, ?>) type).getKeysType();
            }
            else if (type instanceof MapType)
                element = ((MapType<?, ?>) type).getValuesType();
            else if (type instanceof ListType)
                element = ((ListType<?>) type).getElementsType();
            else if (type instanceof SetType)
                element = ((SetType<?>) type).getElementsType();
            else
                throw BulkReadException.unsupported("CONTAINS needs a collection column");
            value(contains.element, column.name.toString(), element, ParameterRole.FILTER, parameters);
            return predicate;
        }
        throw BulkReadException.unsupported("Unsupported WHERE expression: " + predicate.getClass().getSimpleName());
    }

    /** Records a bind marker's parameter; a literal needs none.  Returns the value expression. */
    private static Expression value(Expression value, String name, AbstractType<?> type, ParameterRole role,
                                    Map<Integer, Parameter> parameters)
    {
        if (value instanceof Expression.BindMarker)
        {
            Expression.BindMarker marker = (Expression.BindMarker) value;
            String parameterName = marker.name != null ? marker.name.toString() : name;
            parameters.put(marker.ordinal, new Parameter(marker.ordinal, parameterName, type, role));
            return value;
        }
        if (value instanceof Expression.Literal)
            return value;
        throw BulkReadException.unsupported("Unsupported value: " + value.getClass().getSimpleName());
    }

    private Schema buildResultSchema()
    {
        List<Field> fields = new ArrayList<>(outputs.size());
        for (Output o : outputs)
        {
            switch (o.kind)
            {
                case COLUMN:
                    fields.add(ArrowTypeMapping.columnField(table, o.column, o.name));
                    break;
                case TOKEN:
                    fields.add(ArrowTypeMapping.tokenField(o.name));
                    break;
                case WRITETIME:
                    fields.add(ArrowTypeMapping.writetimeField(o.name, o.column));
                    break;
                case TTL:
                    fields.add(ArrowTypeMapping.ttlField(o.name, o.column));
                    break;
                case AGGREGATE:
                    fields.add(ArrowTypeMapping.partialStateField(o.name, o.state, o.column == null ? null : o.column.type));
                    break;
            }
        }
        return new Schema(fields);
    }

    private Schema buildParameterSchema()
    {
        List<Field> fields = new ArrayList<>(parameters.size());
        Set<String> names = new HashSet<>();
        for (Parameter p : parameters)
        {
            String name = names.add(p.name) ? p.name : p.name + '_' + p.ordinal;
            names.add(name);
            AbstractType<?> type = p.type.isMultiCell() ? p.type.freeze() : p.type;
            fields.add(ArrowTypeMapping.field(name, type, true, Map.of(TYPE_NAME, ArrowTypeMapping.cqlTypeName(type))));
        }
        return new Schema(fields);
    }
}
