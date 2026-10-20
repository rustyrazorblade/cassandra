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
package org.apache.cassandra.cql3.tree;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import javax.annotation.Nullable;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.CqlParser;
import org.apache.cassandra.cql3.QualifiedName;
import org.apache.cassandra.cql3.selection.RawSelector;
import org.apache.cassandra.cql3.selection.Selectable;

/**
 * Builds AST nodes from ANTLR4 CqlParser contexts. Scoped to corpus-tested SELECT constructs.
 * Expression nodes carry parser-built Selectable.Raw/Term.Raw; SelectAst carries RawStatement.
 */
public final class AstBuilder
{
    private final Map<Token, BindMarkerInfo> bindMarkersByToken = new HashMap<>();

    private static final class BindMarkerInfo
    {
        final int ordinal;
        @Nullable
        final ColumnIdentifier name;

        BindMarkerInfo(int ordinal, @Nullable ColumnIdentifier name)
        {
            this.ordinal = ordinal;
            this.name = name;
        }
    }

    private AstBuilder()
    {
    }

    public static Statement build(CqlParser.QueryContext ctx)
    {
        AstBuilder builder = new AstBuilder();
        builder.assignBindMarkerOrdinals(ctx);

        if (ctx.cqlStatement() != null && ctx.cqlStatement().selectStatement() != null)
            return builder.buildSelectAst(ctx.cqlStatement().selectStatement());

        throw new UnsupportedAstException("Only SELECT supported in POC");
    }

    private void assignBindMarkerOrdinals(ParserRuleContext ctx)
    {
        Map<Integer, CqlParser.MarkerContext> markersByPosition = new TreeMap<>();
        collectBindMarkerContexts(ctx, markersByPosition);

        int ordinal = 0;
        for (CqlParser.MarkerContext marker : markersByPosition.values())
        {
            ColumnIdentifier name = null;
            if (marker.noncol_ident() != null)
                name = marker.noncol_ident().id;

            bindMarkersByToken.put(marker.getStart(), new BindMarkerInfo(ordinal++, name));
        }
    }

    private void collectBindMarkerContexts(ParseTree tree, Map<Integer, CqlParser.MarkerContext> markers)
    {
        if (tree instanceof CqlParser.MarkerContext)
        {
            CqlParser.MarkerContext m = (CqlParser.MarkerContext) tree;
            markers.put(m.getStart().getTokenIndex(), m);
        }

        if (tree instanceof ParserRuleContext)
        {
            ParserRuleContext ctx = (ParserRuleContext) tree;
            for (int i = 0; i < ctx.getChildCount(); i++)
                collectBindMarkerContexts(ctx.getChild(i), markers);
        }
    }

    private SelectAst buildSelectAst(CqlParser.SelectStatementContext ctx)
    {
        AstNode.SourceSpan span = span(ctx);

        boolean isJson = ctx.K_JSON() != null;
        boolean isDistinct = ctx.selectClause() != null && ctx.selectClause().K_DISTINCT() != null;

        List<SelectAst.SelectItemAst> items = buildSelectItems(ctx.selectClause());
        FromRelation from = buildFrom(ctx.columnFamilyName());

        SelectAst.WhereAst where = null;
        if (ctx.whereClause() != null)
            where = buildWhere(ctx.whereClause());

        SelectAst.GroupByAst groupBy = null;
        if (!ctx.groupByClause().isEmpty())
            groupBy = buildGroupBy(ctx.groupByClause());
        SelectAst.OrderByAst orderBy = null;
        if (!ctx.orderByClause().isEmpty())
            orderBy = buildOrderBy(ctx.orderByClause());

        Expression limit = null;
        Expression perPartitionLimit = null;

        // Extract limits from intValue contexts
        // Order: if PER PARTITION LIMIT present, it comes first, then LIMIT
        if (!ctx.intValue().isEmpty())
        {
            if (ctx.K_PER() != null && ctx.K_PARTITION() != null && ctx.intValue().size() >= 1)
            {
                // Has PER PARTITION LIMIT
                perPartitionLimit = buildExprFromIntValue(ctx.intValue(0));
                if (ctx.intValue().size() >= 2)
                    limit = buildExprFromIntValue(ctx.intValue(1));
            }
            else if (ctx.intValue().size() >= 1)
            {
                // Only LIMIT (no PER PARTITION)
                limit = buildExprFromIntValue(ctx.intValue(0));
            }
        }

        boolean allowFiltering = ctx.K_ALLOW() != null && ctx.K_FILTERING() != null;

        // Carry the parser-built RawStatement for POC lowering
        return new SelectAst(span, isDistinct, isJson, items, from, where, groupBy, orderBy,
                             perPartitionLimit, limit, allowFiltering, new HashMap<>(), ctx.expr);
    }

    private List<SelectAst.SelectItemAst> buildSelectItems(CqlParser.SelectClauseContext ctx)
    {
        List<SelectAst.SelectItemAst> items = new ArrayList<>();

        if (ctx != null && ctx.selectors() != null)
        {
            for (CqlParser.SelectorContext sctx : ctx.selectors().selector())
            {
                RawSelector rawSelector = sctx.s;
                Selectable.Raw raw = rawSelector.selectable;

                Expression expr = buildExprFromSelectable(sctx, raw);
                items.add(new SelectAst.SelectItemAst(expr, rawSelector.alias));
            }
        }

        return items;
    }

    private Expression buildExprFromSelectable(CqlParser.SelectorContext sctx, Selectable.Raw raw)
    {
        // Try to extract arithmetic from unaliasedSelector
        if (sctx.unaliasedSelector() != null && sctx.unaliasedSelector().selectionAddition() != null)
        {
            CqlParser.SelectionAdditionContext addCtx = sctx.unaliasedSelector().selectionAddition();
            Expression arith = tryBuildArithmetic(addCtx);
            if (arith != null)
                return arith;
            Expression call = tryBuildSelectionFunction(sctx.unaliasedSelector());
            if (call != null)
                return call;
        }

        // Fallback: ColumnRef
        QualifiedName name;
        if (raw instanceof Selectable.RawIdentifier)
        {
            Selectable.RawIdentifier ident = (Selectable.RawIdentifier) raw;
            name = new QualifiedName(null, ident.toFieldIdentifier().toString());
        }
        else
        {
            name = new QualifiedName(null, "col");
        }

        return new Expression.ColumnRef(span(sctx), name, raw);
    }

    /** The selector with no operator, field or element selection, or null. */
    private static CqlParser.SimpleUnaliasedSelectorContext simpleSelector(CqlParser.UnaliasedSelectorContext ctx)
    {
        CqlParser.SelectionAdditionContext addition = ctx.selectionAddition();
        if (addition == null || addition.selectionMultiplication().size() != 1)
            return null;
        CqlParser.SelectionMultiplicationContext multiplication = addition.selectionMultiplication(0);
        if (multiplication.selectionGroup().size() != 1)
            return null;
        CqlParser.SelectionGroupContext group = multiplication.selectionGroup(0);
        CqlParser.SelectionGroupWithoutFieldContext withoutField;
        if (group.selectionGroupWithField() != null)
        {
            if (group.selectionGroupWithField().selectorModifier().getChildCount() != 0)
                return null;
            withoutField = group.selectionGroupWithField().selectionGroupWithoutField();
        }
        else
        {
            withoutField = group.selectionGroupWithoutField();
        }
        return withoutField == null ? null : withoutField.simpleUnaliasedSelector();
    }

    /**
     * count(*), WRITETIME, TTL, MAXWRITETIME and calls whose arguments are columns, as FunctionCall nodes
     * with ColumnRef arguments; null for any other selector.
     */
    private Expression tryBuildSelectionFunction(CqlParser.UnaliasedSelectorContext ctx)
    {
        CqlParser.SimpleUnaliasedSelectorContext simple = simpleSelector(ctx);
        if (simple == null || simple.selectionFunction() == null)
            return null;
        CqlParser.SelectionFunctionContext f = simple.selectionFunction();
        if (f.K_COUNT() != null && f.f == null)
            return new Expression.FunctionCall(span(f), new QualifiedName(null, "count"), new ArrayList<>(), true);

        String cellFunction = f.K_WRITETIME() != null ? "writetime" : f.K_TTL() != null ? "ttl" : f.K_MAXWRITETIME() != null ? "maxwritetime" : null;
        if (cellFunction != null)
        {
            if (f.m != null && f.m.getChildCount() != 0)
                return null;
            List<Expression> args = new ArrayList<>();
            args.add(columnRef(f.c));
            return new Expression.FunctionCall(span(f), new QualifiedName(null, cellFunction), args, false);
        }

        if (f.f == null)
            return null;
        List<Expression> args = new ArrayList<>();
        if (f.args != null)
        {
            for (CqlParser.UnaliasedSelectorContext arg : f.args.unaliasedSelector())
            {
                CqlParser.SimpleUnaliasedSelectorContext argSelector = simpleSelector(arg);
                if (argSelector == null || argSelector.sident() == null)
                    return null;
                args.add(columnRef(argSelector.sident()));
            }
        }
        return new Expression.FunctionCall(span(f), new QualifiedName(f.f.s.keyspace, f.f.s.name), args, false);
    }

    private Expression columnRef(CqlParser.SidentContext ident)
    {
        return new Expression.ColumnRef(span(ident), new QualifiedName(null, ident.id.toFieldIdentifier().toString()), ident.id);
    }

    private Expression tryBuildArithmetic(CqlParser.SelectionAdditionContext ctx)
    {
        if (ctx.selectionMultiplication().size() == 2)
        {
            // Binary addition or subtraction
            Expression left = tryBuildMultiplication(ctx.selectionMultiplication(0));
            Expression right = tryBuildMultiplication(ctx.selectionMultiplication(1));
            if (left != null && right != null)
            {
                // Read the operator token between the two operands (child index 1)
                String opText = ctx.getChild(1).getText();
                Expression.Arithmetic.Operator op = opText.equals("+")
                    ? Expression.Arithmetic.Operator.ADD
                    : Expression.Arithmetic.Operator.SUBTRACT;
                return new Expression.Arithmetic(span(ctx), op, left, right);
            }
        }
        return null;
    }

    private Expression tryBuildMultiplication(CqlParser.SelectionMultiplicationContext ctx)
    {
        if (ctx.selectionGroup().size() == 2)
        {
            // Binary multiplication, division, or modulo
            Expression left = tryBuildSelectionGroup(ctx.selectionGroup(0));
            Expression right = tryBuildSelectionGroup(ctx.selectionGroup(1));
            if (left != null && right != null)
            {
                // Read the operator token between the two operands (child index 1)
                String opText = ctx.getChild(1).getText();
                Expression.Arithmetic.Operator op;
                if (opText.equals("*"))
                    op = Expression.Arithmetic.Operator.MULTIPLY;
                else if (opText.equals("/"))
                    op = Expression.Arithmetic.Operator.DIVIDE;
                else
                    op = Expression.Arithmetic.Operator.MODULO;
                return new Expression.Arithmetic(span(ctx), op, left, right);
            }
        }
        else if (ctx.selectionGroup().size() == 1)
        {
            return tryBuildSelectionGroup(ctx.selectionGroup(0));
        }
        return null;
    }

    private Expression tryBuildSelectionGroup(CqlParser.SelectionGroupContext ctx)
    {
        // Try to extract primary term
        if (ctx.selectionGroupWithField() != null)
        {
            CqlParser.SelectionGroupWithFieldContext fieldCtx = ctx.selectionGroupWithField();
            if (fieldCtx.selectionGroupWithoutField() != null)
            {
                CqlParser.SelectionGroupWithoutFieldContext withoutCtx = fieldCtx.selectionGroupWithoutField();
                if (withoutCtx.simpleUnaliasedSelector() != null)
                {
                    CqlParser.SimpleUnaliasedSelectorContext simpleCtx = withoutCtx.simpleUnaliasedSelector();
                    if (simpleCtx.sident() != null)
                    {
                        // Simple column reference
                        CqlParser.SidentContext sidCtx = simpleCtx.sident();
                        String text = sidCtx.getText();
                        return new Expression.ColumnRef(span(sidCtx), new QualifiedName(null, text));
                    }
                    else if (simpleCtx.selectionLiteral() != null)
                    {
                        // Literal
                        return buildExprFromSelectionLiteral(simpleCtx.selectionLiteral());
                    }
                }
            }
        }
        return null;
    }

    private Expression buildExprFromSelectionLiteral(CqlParser.SelectionLiteralContext ctx)
    {
        if (ctx.constant() != null)
            return buildExprFromConstant(ctx.constant());
        String text = ctx.getText();
        return new Expression.Literal(span(ctx), text);
    }

    private Expression buildExprFromConstant(CqlParser.ConstantContext ctx)
    {
        String text = ctx.getText();
        if (text.matches("-?\\d+"))
            return new Expression.Literal(span(ctx), Long.parseLong(text));
        if (text.startsWith("'") && text.endsWith("'"))
        {
            String unquoted = text.substring(1, text.length() - 1).replace("''", "'");
            return new Expression.Literal(span(ctx), unquoted);
        }
        return new Expression.Literal(span(ctx), text);
    }

    private FromRelation buildFrom(CqlParser.ColumnFamilyNameContext ctx)
    {
        QualifiedName tableName = ctx.name != null ? ctx.name : new QualifiedName(null, "tbl");
        return new FromRelation.TableRef(span(ctx), tableName);
    }

    private SelectAst.WhereAst buildWhere(CqlParser.WhereClauseContext ctx)
    {
        List<Expression> predicates = new ArrayList<>();

        for (CqlParser.RelationOrExpressionContext roeCtx : ctx.relationOrExpression())
        {
            if (roeCtx.relation() != null)
            {
                Expression predicate = buildRelation(roeCtx.relation());
                if (predicate != null)
                    predicates.add(predicate);
            }
            else if (roeCtx.customIndexExpression() != null)
            {
                CqlParser.CustomIndexExpressionContext custom = roeCtx.customIndexExpression();
                predicates.add(new Expression.CustomIndexExpr(span(custom), custom.idxName().getText(), buildExprFromTerm(custom.t)));
            }
        }

        return new SelectAst.WhereAst(predicates);
    }

    private SelectAst.GroupByAst buildGroupBy(List<CqlParser.GroupByClauseContext> clauses)
    {
        List<Expression> keys = new ArrayList<>();
        for (CqlParser.GroupByClauseContext clause : clauses)
        {
            Expression key = clause.unaliasedSelector() == null ? null : buildGroupingKey(clause.unaliasedSelector());
            if (key == null)
                throw new UnsupportedAstException("Unsupported GROUP BY term: " + clause.getText());
            keys.add(key);
        }
        return new SelectAst.GroupByAst(keys);
    }

    private Expression buildGroupingKey(CqlParser.UnaliasedSelectorContext ctx)
    {
        if (ctx.selectionAddition() == null || ctx.selectionAddition().selectionMultiplication().size() != 1)
            return null;
        Expression key = tryBuildMultiplication(ctx.selectionAddition().selectionMultiplication(0));
        return key instanceof Expression.ColumnRef ? key : null;
    }

    private SelectAst.OrderByAst buildOrderBy(List<CqlParser.OrderByClauseContext> clauses)
    {
        List<SelectAst.OrderingItem> orderings = new ArrayList<>();

        for (CqlParser.OrderByClauseContext clause : clauses)
        {
            if (clause.cident() != null)
            {
                Expression expr = new Expression.ColumnRef(span(clause.cident()), extractQualifiedName(clause.cident()));
                SelectAst.OrderingItem.Direction dir = SelectAst.OrderingItem.Direction.ASC;
                if (clause.K_DESC() != null)
                    dir = SelectAst.OrderingItem.Direction.DESC;
                orderings.add(new SelectAst.OrderingItem(expr, dir));
            }
        }

        return new SelectAst.OrderByAst(orderings);
    }

    private Expression buildRelation(CqlParser.RelationContext ctx)
    {
        // Parenthesized: ( relation )
        if (ctx.relation() != null)
            return buildRelation(ctx.relation());

        // token(a, b) relationType term
        if (ctx.K_TOKEN() != null && ctx.l != null && ctx.relationType() != null)
        {
            List<Expression> keys = new ArrayList<>();
            for (CqlParser.CidentContext ident : ctx.l.cident())
                keys.add(new Expression.ColumnRef(span(ident), extractQualifiedName(ident)));
            Expression token = new Expression.TokenExpr(span(ctx.l), keys);
            return new Expression.Comparison(span(ctx), token, mapRelationTypeToOperator(ctx.relationType()), buildExprFromTerm(ctx.t));
        }

        // Map element: cident [ term ] relationType term
        if (ctx.cident() != null && ctx.key != null && ctx.relationType() != null)
        {
            Expression column = new Expression.ColumnRef(span(ctx.cident()), extractQualifiedName(ctx.cident()));
            Expression element = new Expression.ElementAccess(span(ctx.cident()), column, buildExprFromTerm(ctx.key));
            return new Expression.Comparison(span(ctx), element, mapRelationTypeToOperator(ctx.relationType()), buildExprFromTerm(ctx.t));
        }

        // CONTAINS and CONTAINS KEY; NOT CONTAINS has no AST node
        if (ctx.cident() != null && ctx.rtContainsOperator != null)
        {
            if (ctx.rtContainsOperator.K_NOT() != null)
                throw new UnsupportedAstException("Unsupported relation: " + ctx.getText());
            Expression column = new Expression.ColumnRef(span(ctx.cident()), extractQualifiedName(ctx.cident()));
            return new Expression.ContainsExpr(span(ctx), column, buildExprFromTerm(ctx.t), ctx.rtContainsOperator.K_KEY() != null);
        }

        // Simple: cident relationType term
        if (ctx.cident() != null && ctx.relationType() != null && !ctx.term().isEmpty())
        {
            Expression left = new Expression.ColumnRef(span(ctx.cident()), extractQualifiedName(ctx.cident()));
            Expression.Comparison.Operator op = mapRelationTypeToOperator(ctx.relationType());
            Expression right = buildExprFromTerm(ctx.term(0));
            return new Expression.Comparison(span(ctx), left, op, right);
        }

        // IN: cident IN ( term, term, ... ); NOT IN and IN ? have no AST node
        if (ctx.cident() != null && ctx.inValue != null)
        {
            if (ctx.rtInOperator.K_NOT() != null || ctx.inValue.terms() == null)
                throw new UnsupportedAstException("Unsupported relation: " + ctx.getText());
            Expression left = new Expression.ColumnRef(span(ctx.cident()), extractQualifiedName(ctx.cident()));
            List<Expression> values = new ArrayList<>();

            if (ctx.inValue.terms() != null)
            {
                for (CqlParser.TermContext termCtx : ctx.inValue.terms().term())
                    values.add(buildExprFromTerm(termCtx));
            }
            // inMarker is for single marker representing the whole list, skip for now
            // The corpus tests use explicit term lists

            return new Expression.InExpr(span(ctx), left, values);
        }

        throw new UnsupportedAstException("Unsupported relation: " + ctx.getText());
    }

    private Expression buildExprFromTerm(CqlParser.TermContext ctx)
    {
        CqlParser.MarkerContext marker = findMarker(ctx);
        if (marker != null)
        {
            BindMarkerInfo info = bindMarkersByToken.get(marker.getStart());
            if (info != null)
                return new Expression.BindMarker(span(marker), info.ordinal, info.name);
        }

        String text = ctx.getText();
        if (text.matches("-?\\d+"))
            return new Expression.Literal(span(ctx), Long.parseLong(text), ctx.raw);

        if (text.startsWith("'") && text.endsWith("'"))
        {
            String unquoted = text.substring(1, text.length() - 1).replace("''", "'");
            return new Expression.Literal(span(ctx), unquoted, ctx.raw);
        }

        // Any other literal: keep its text and the parser-built Term.Raw.
        return new Expression.Literal(span(ctx), text, ctx.raw);
    }

    private Expression buildExprFromIntValue(CqlParser.IntValueContext ctx)
    {
        if (ctx.marker() != null)
        {
            CqlParser.MarkerContext marker = ctx.marker();
            BindMarkerInfo info = bindMarkersByToken.get(marker.getStart());
            if (info != null)
                return new Expression.BindMarker(span(marker), info.ordinal, info.name);
        }

        if (ctx.INTEGER() != null)
        {
            long value = Long.parseLong(ctx.INTEGER().getText());
            return new Expression.Literal(span(ctx), value);
        }

        throw new UnsupportedAstException("Unsupported intValue: " + ctx.getText());
    }

    private CqlParser.MarkerContext findMarker(ParseTree tree)
    {
        if (tree instanceof CqlParser.MarkerContext)
            return (CqlParser.MarkerContext) tree;

        if (tree instanceof ParserRuleContext)
        {
            ParserRuleContext ctx = (ParserRuleContext) tree;
            for (int i = 0; i < ctx.getChildCount(); i++)
            {
                CqlParser.MarkerContext found = findMarker(ctx.getChild(i));
                if (found != null)
                    return found;
            }
        }

        return null;
    }

    private QualifiedName extractQualifiedName(CqlParser.CidentContext ctx)
    {
        // The parsed identifier: unquoted names are lower case, quoted names keep their case and lose the quotes.
        if (ctx.id != null)
            return new QualifiedName(null, ctx.id.toString());
        if (ctx.ident() != null)
            return new QualifiedName(null, ctx.ident().getText());
        return new QualifiedName(null, ctx.getText());
    }

    private Expression.Comparison.Operator mapRelationTypeToOperator(CqlParser.RelationTypeContext ctx)
    {
        String text = ctx.getText();
        switch (text)
        {
            case "=": return Expression.Comparison.Operator.EQ;
            case "!=":
            case "<>": return Expression.Comparison.Operator.NEQ;
            case "<": return Expression.Comparison.Operator.LT;
            case "<=": return Expression.Comparison.Operator.LTE;
            case ">": return Expression.Comparison.Operator.GT;
            case ">=": return Expression.Comparison.Operator.GTE;
            default: throw new UnsupportedAstException("Unknown operator: " + text);
        }
    }

    private AstNode.SourceSpan span(ParserRuleContext ctx)
    {
        Token start = ctx.getStart();
        Token stop = ctx.getStop();
        return new AstNode.SourceSpan(start.getLine(), start.getCharPositionInLine(),
                                      stop.getLine(), stop.getCharPositionInLine());
    }
}
