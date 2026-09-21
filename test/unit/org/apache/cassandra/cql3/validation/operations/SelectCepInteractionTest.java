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
package org.apache.cassandra.cql3.validation.operations;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_CASE_EXPRESSION_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_SUBQUERY_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_WINDOW_FUNCTION_ENABLED;

/**
 * Feature-interaction matrix for the CQL CEP research features on this stack: IN-subqueries,
 * broadcast hash JOIN, ROW_NUMBER window functions, arena ORDER BY / aggregation, CASE
 * expressions, the JSONB type and its functions, and partition-level aggregation.
 *
 * <p>Every CEP flag is turned ON for every test here so that a rejection can only come from a
 * real, deliberate cross-feature guard and never from a feature gate being off.  Positive tests
 * assert the exact rows (and ordering where the feature defines it).  Rejection tests pin a
 * documented deny-list message so a future change that silently drops the guard fails loudly.</p>
 *
 * <p>Sibling files (SelectJoinTest, SelectSubqueryTest, SelectWindowFunctionTest) already pin a
 * few of these deny-list entries; the cases here are the cross-feature pairs and triples that were
 * previously untested.  Any REAL correctness bug discovered while building this matrix is left as
 * an {@code @Ignore}d, precisely-documented test rather than being papered over.</p>
 *
 * <p>Note on JSONB: {@code jsonb_get_text} returns the value's JSON serialization, so a string
 * value {@code fruit} comes back as the seven-character text {@code "fruit"} (the double quotes
 * are part of the returned text).  That is a single-feature JSONB semantics choice, not an
 * interaction defect, so the JSONB interaction tests either route through {@code jsonb_exists}
 * (a clean boolean) or assert the quoted text explicitly.</p>
 */
public class SelectCepInteractionTest extends CQLTester
{
    @Before
    public void enableAllCepFeatures()
    {
        CQL_CASE_EXPRESSION_ENABLED.setBoolean(true);
        CQL_JOIN_ENABLED.setBoolean(true);
        CQL_SUBQUERY_ENABLED.setBoolean(true);
        CQL_WINDOW_FUNCTION_ENABLED.setBoolean(true);
    }

    @After
    public void resetAllCepFeatures()
    {
        CQL_CASE_EXPRESSION_ENABLED.reset();
        CQL_JOIN_ENABLED.reset();
        CQL_SUBQUERY_ENABLED.reset();
        CQL_WINDOW_FUNCTION_ENABLED.reset();
    }

    /** Fully-qualifies a table name so a raw multi-table query can reference it. */
    private String fq(String table)
    {
        return keyspace() + '.' + table;
    }

    // =============================================================================================
    // SUBQUERY x CASE
    // =============================================================================================

    /**
     * CASE in the inner subquery's projection.  The inner maps v -> a partition key of the outer
     * table with a CASE, and the outer is restricted by the resulting set.  Proves a CASE result
     * can drive the IN set.
     */
    @Test
    public void testCaseInsideSubqueryProjection() throws Throwable
    {
        String inner = fq(createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)"));
        execute("INSERT INTO " + inner + " (k, v) VALUES (1, 1)");
        execute("INSERT INTO " + inner + " (k, v) VALUES (2, 2)");
        execute("INSERT INTO " + inner + " (k, v) VALUES (3, 9)");

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val text)");
        execute("INSERT INTO %s (pk, val) VALUES (100, 'a')");
        execute("INSERT INTO %s (pk, val) VALUES (200, 'b')");
        execute("INSERT INTO %s (pk, val) VALUES (300, 'c')");

        // CASE v WHEN 1 -> 100, WHEN 2 -> 200, ELSE 300.  Inner rows map to {100, 200, 300}.
        assertRowsIgnoringOrder(execute("SELECT pk, val FROM %s WHERE pk IN " +
                                        "(SELECT CASE v WHEN 1 THEN 100 WHEN 2 THEN 200 ELSE 300 END FROM " + inner + ")"),
                                row(100, "a"),
                                row(200, "b"),
                                row(300, "c"));
    }

    /**
     * CASE in the OUTER projection while the outer is restricted by an IN-subquery.  The subquery
     * picks the partitions; the CASE decorates each surviving row.
     */
    @Test
    public void testCaseOuterProjectionWithSubqueryRestriction() throws Throwable
    {
        String inner = fq(createTable("CREATE TABLE %s (k int PRIMARY KEY)"));
        execute("INSERT INTO " + inner + " (k) VALUES (1)");
        execute("INSERT INTO " + inner + " (k) VALUES (3)");

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (pk, v) VALUES (1, 5)");
        execute("INSERT INTO %s (pk, v) VALUES (2, 50)");
        execute("INSERT INTO %s (pk, v) VALUES (3, 500)");

        // Only pk 1 and 3 survive the subquery; pk 2 is filtered out entirely.
        assertRowsIgnoringOrder(execute("SELECT pk, CASE WHEN v > 100 THEN 'big' ELSE 'small' END FROM %s " +
                                        "WHERE pk IN (SELECT k FROM " + inner + ")"),
                                row(1, "small"),
                                row(3, "big"));
    }

    // =============================================================================================
    // WINDOW x CASE  (single partition; window engages the arena)
    // =============================================================================================

    /**
     * A CASE projection alongside ROW_NUMBER.  The rank follows the window ORDER BY (v ascending),
     * and the CASE is evaluated per row.  Storage order (ck) is deliberately not the v order.
     */
    @Test
    public void testWindowWithCaseProjection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 30)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 10)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 20)");

        // Sorted by v asc: (ck2,v10) rank1 'lo', (ck3,v20) rank2 'hi', (ck1,v30) rank3 'hi'.
        assertRows(execute("SELECT ck, CASE WHEN v >= 20 THEN 'hi' ELSE 'lo' END, " +
                           "ROW_NUMBER() OVER (ORDER BY v ASC) FROM %s WHERE pk = 1"),
                   row(2, "lo", 1L),
                   row(3, "hi", 2L),
                   row(1, "hi", 3L));
    }

    // =============================================================================================
    // ARENA ORDER BY x CASE  (single partition; non-clustering ORDER BY engages the arena)
    // =============================================================================================

    /**
     * A CASE projection over an arena ORDER BY on a non-clustering column.  Ordering follows v; the
     * CASE decorates each row.
     */
    @Test
    public void testArenaOrderByWithCaseProjection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 30)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 10)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 20)");

        assertRows(execute("SELECT ck, CASE WHEN v >= 20 THEN 'hi' ELSE 'lo' END FROM %s " +
                           "WHERE pk = 1 ORDER BY v ASC"),
                   row(2, "lo"),
                   row(3, "hi"),
                   row(1, "hi"));
    }

    // =============================================================================================
    // JSONB x CASE / WINDOW / ARENA ORDER BY
    // =============================================================================================

    /**
     * A JSONB column routed through a CASE via {@code jsonb_exists} (a clean boolean predicate).
     * Proves JSONB scalar functions compose inside CASE.  A searched CASE requires an explicit
     * comparison in every WHEN, so the boolean-returning function is compared to {@code true}
     * rather than used bare.
     */
    @Test
    public void testJsonbThroughCase() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, data jsonb)");
        execute("INSERT INTO %s (pk, data) VALUES (1, jsonb_from_text('{\"fruit\":true}'))");
        execute("INSERT INTO %s (pk, data) VALUES (2, jsonb_from_text('{\"veg\":true}'))");

        assertRowsIgnoringOrder(execute("SELECT pk, CASE WHEN jsonb_exists(data, 'fruit') = true THEN 'F' ELSE 'O' END FROM %s"),
                                row(1, "F"),
                                row(2, "O"));
    }

    /**
     * A JSONB scalar projected through a ROW_NUMBER window.  The projected text must be buffered in
     * the arena alongside the sort key and shipped in window (v) order.  jsonb_get_text returns the
     * JSON serialization, so the value text carries its quotes.
     */
    @Test
    public void testJsonbProjectedThroughWindow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, data jsonb, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v, data) VALUES (1, 1, 30, jsonb_from_text('{\"name\":\"c\"}'))");
        execute("INSERT INTO %s (pk, ck, v, data) VALUES (1, 2, 10, jsonb_from_text('{\"name\":\"a\"}'))");
        execute("INSERT INTO %s (pk, ck, v, data) VALUES (1, 3, 20, jsonb_from_text('{\"name\":\"b\"}'))");

        assertRows(execute("SELECT ck, jsonb_get_text(data, 'name'), ROW_NUMBER() OVER (ORDER BY v) FROM %s WHERE pk = 1"),
                   row(2, "\"a\"", 1L),
                   row(3, "\"b\"", 2L),
                   row(1, "\"c\"", 3L));
    }

    /**
     * A JSONB scalar projected through an arena ORDER BY on a non-clustering column.  Ordering
     * follows v; the projected JSONB text rides through the arena buffer.
     */
    @Test
    public void testJsonbProjectedThroughArenaOrderBy() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, data jsonb, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v, data) VALUES (1, 1, 30, jsonb_from_text('{\"name\":\"c\"}'))");
        execute("INSERT INTO %s (pk, ck, v, data) VALUES (1, 2, 10, jsonb_from_text('{\"name\":\"a\"}'))");
        execute("INSERT INTO %s (pk, ck, v, data) VALUES (1, 3, 20, jsonb_from_text('{\"name\":\"b\"}'))");

        assertRows(execute("SELECT ck, jsonb_get_text(data, 'name') FROM %s WHERE pk = 1 ORDER BY v"),
                   row(2, "\"a\""),
                   row(3, "\"b\""),
                   row(1, "\"c\""));
    }

    // =============================================================================================
    // BOUNDARY: empty JOIN build side, empty subquery
    // =============================================================================================

    /**
     * A JOIN whose build side has no matching row yields an empty result (not an error, not a
     * spurious row).
     */
    @Test
    public void testJoinEmptyBuildSide() throws Throwable
    {
        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int PRIMARY KEY, label text)");
        execute(String.format("INSERT INTO %s (id, val) VALUES (1, 'a')", fq(t1)));
        execute(String.format("INSERT INTO %s (id, val) VALUES (2, 'b')", fq(t1)));
        // t2 is empty: no build rows at all.

        assertEmpty(execute("SELECT id, val FROM " + fq(t1) + " JOIN " + fq(t2) +
                            " ON " + t1 + ".id = " + t2 + ".bid"));
    }

    /**
     * A JOIN with populated build rows that simply do not match any probe key also yields empty.
     */
    @Test
    public void testJoinNoMatchingBuildRows() throws Throwable
    {
        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int PRIMARY KEY, label text)");
        execute(String.format("INSERT INTO %s (id, val) VALUES (1, 'a')", fq(t1)));
        execute(String.format("INSERT INTO %s (bid, label) VALUES (99, 'z')", fq(t2)));

        assertEmpty(execute("SELECT id, val FROM " + fq(t1) + " JOIN " + fq(t2) +
                            " ON " + t1 + ".id = " + t2 + ".bid"));
    }

    /**
     * A subquery that resolves to the empty set filters the outer query to empty, even with a CASE
     * projection that would otherwise decorate rows.
     */
    @Test
    public void testEmptySubqueryWithCaseProjection() throws Throwable
    {
        String inner = fq(createTable("CREATE TABLE %s (k int PRIMARY KEY, keep boolean)"));
        execute("INSERT INTO " + inner + " (k, keep) VALUES (1, false)");
        execute("INSERT INTO " + inner + " (k, keep) VALUES (2, false)");

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (pk, v) VALUES (1, 5)");
        execute("INSERT INTO %s (pk, v) VALUES (2, 50)");

        // Inner filters to no rows, so the IN set is empty and the outer projection never fires.
        assertEmpty(execute("SELECT pk, CASE WHEN v > 100 THEN 'big' ELSE 'small' END FROM %s " +
                            "WHERE pk IN (SELECT k FROM " + inner + " WHERE keep = true ALLOW FILTERING)"));
    }

    // =============================================================================================
    // DENY-LIST PINS (deliberate cross-feature rejections)
    // =============================================================================================

    /**
     * WINDOW x AGGREGATION: ROW_NUMBER cannot coexist with an aggregate function in the same SELECT.
     */
    @Test
    public void testRejectWindowWithAggregate() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 30)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 10)");

        assertInvalidMessage("ROW_NUMBER does not support aggregate functions",
                             "SELECT SUM(v), ROW_NUMBER() OVER (ORDER BY v) FROM %s WHERE pk = 1");
    }

    /**
     * WINDOW x IN-SUBQUERY: a window query must restrict a single partition with equality; an
     * IN-subquery on the partition key is rejected.
     */
    @Test
    public void testRejectWindowOverInSubquery() throws Throwable
    {
        String inner = fq(createTable("CREATE TABLE %s (k int PRIMARY KEY)"));
        execute("INSERT INTO " + inner + " (k) VALUES (1)");

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 30)");

        assertInvalidMessage("ROW_NUMBER does not support IN on the partition key",
                             "SELECT ck, ROW_NUMBER() OVER (ORDER BY v) FROM %s " +
                             "WHERE pk IN (SELECT k FROM " + inner + ")");
    }

    /**
     * JOIN x CASE: a CASE in the SELECT list builds a processing selection whose row layout would
     * break the synthetic join-key slice, so it is rejected as a function in the SELECT clause.
     */
    @Test
    public void testRejectJoinWithCaseInSelect() throws Throwable
    {
        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int PRIMARY KEY, label text)");
        execute(String.format("INSERT INTO %s (id, val) VALUES (1, 'a')", fq(t1)));
        execute(String.format("INSERT INTO %s (bid, label) VALUES (1, 'x')", fq(t2)));

        assertInvalidMessage("JOIN does not support a function in the SELECT clause",
                             "SELECT id, CASE WHEN val = 'a' THEN 1 ELSE 0 END FROM " + fq(t1) +
                             " JOIN " + fq(t2) + " ON " + t1 + ".id = " + t2 + ".bid");
    }

    /**
     * JOIN x ORDER BY (arena): a JOIN cannot be ordered because the join result is not a
     * partition-restricted single-table scan; ORDER BY needs an EQ or IN on the partition key.
     */
    @Test
    public void testRejectJoinWithOrderBy() throws Throwable
    {
        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int PRIMARY KEY, label text)");
        execute(String.format("INSERT INTO %s (id, val) VALUES (1, 'a')", fq(t1)));
        execute(String.format("INSERT INTO %s (bid, label) VALUES (1, 'x')", fq(t2)));

        assertInvalidMessage("ORDER BY is only supported when the partition key is restricted by an EQ or an IN",
                             "SELECT id, val FROM " + fq(t1) + " JOIN " + fq(t2) +
                             " ON " + t1 + ".id = " + t2 + ".bid ORDER BY val");
    }

    /**
     * JOIN x SUBQUERY: an IN-subquery in the WHERE of a JOIN statement is rejected.  (Also pinned in
     * SelectJoinTest; kept here so the matrix is self-contained.)
     */
    @Test
    public void testRejectJoinWithSubquery() throws Throwable
    {
        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int PRIMARY KEY, label text)");
        String inner = fq(createTable("CREATE TABLE %s (k int PRIMARY KEY)"));
        execute(String.format("INSERT INTO %s (id, val) VALUES (1, 'a')", fq(t1)));
        execute(String.format("INSERT INTO %s (bid, label) VALUES (1, 'x')", fq(t2)));
        execute("INSERT INTO " + inner + " (k) VALUES (1)");

        assertInvalidMessage("JOIN does not support a subquery",
                             "SELECT id, val FROM " + fq(t1) + " JOIN " + fq(t2) +
                             " ON " + t1 + ".id = " + t2 + ".bid WHERE id IN (SELECT k FROM " + inner + ")");
    }

    /**
     * SUBQUERY x AGGREGATION: an aggregate in the inner projection is rejected (the inner must
     * project a plain single column).  (Also pinned in SelectSubqueryTest.)
     */
    @Test
    public void testRejectSubqueryInnerAggregate() throws Throwable
    {
        String inner = fq(createTable("CREATE TABLE %s (k int PRIMARY KEY)"));
        execute("INSERT INTO " + inner + " (k) VALUES (1)");

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (pk, v) VALUES (1, 'a')");

        assertInvalidMessage("aggregate functions",
                             "SELECT pk, v FROM %s WHERE pk IN (SELECT count(k) FROM " + inner + ")");
    }
}
