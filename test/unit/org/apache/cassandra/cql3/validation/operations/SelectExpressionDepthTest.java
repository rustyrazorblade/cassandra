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
import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_CASE_EXPRESSION_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_EXPRESSION_MAX_DEPTH;

/**
 * Tests for the prepare-time maximum nesting depth guard on the SELECT projection expression tree.
 * The limit is configured by the {@code cassandra.cql.expression.max_depth} system property and is
 * enforced before the recursive {@code Selectable.Raw.prepare} runs, so a pathologically deep
 * expression is rejected without a {@link StackOverflowError}.
 */
public class SelectExpressionDepthTest extends CQLTester
{
    // A small limit keeps the AT/OVER-limit expressions short and deterministic. Only SELECT
    // projection expressions are measured, so this does not affect table creation or system queries.
    private static final int LIMIT = 10;

    @Before
    public void setUp()
    {
        CQL_CASE_EXPRESSION_ENABLED.setBoolean(true);
        CQL_EXPRESSION_MAX_DEPTH.setInt(LIMIT);
    }

    @After
    public void tearDown()
    {
        CQL_CASE_EXPRESSION_ENABLED.reset();
        CQL_EXPRESSION_MAX_DEPTH.reset();
    }

    // --- Arithmetic (nested functions) ------------------------------------------------------

    @Test
    public void testArithmeticAtLimitPreparesAndExecutes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 0)");

        // n additions produce a left-nested tree of depth n + 1; n = LIMIT - 1 sits exactly at the limit.
        String expr = nestedArithmetic(LIMIT - 1);
        assertRows(execute("SELECT " + expr + " FROM %s"), row(1 + (LIMIT - 1)));
    }

    @Test
    public void testArithmeticOnePastLimitIsRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        // n = LIMIT additions push the deepest leaf to depth LIMIT + 1, one past the limit.
        String expr = nestedArithmetic(LIMIT);
        assertInvalidThrowMessage("nested too deeply", InvalidRequestException.class,
                                  "SELECT " + expr + " FROM %s");
    }

    @Test
    public void testPathologicallyDeepArithmeticRejectedWithoutStackOverflow() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        // Arithmetic chains parse iteratively, so the parser survives this depth; the guard must
        // reject it before the recursive prepare would blow the JVM stack. A StackOverflowError is
        // an Error (not an Exception) and would escape assertInvalidThrowMessage and fail the test.
        String expr = nestedArithmetic(100_000);
        assertInvalidThrowMessage("nested too deeply", InvalidRequestException.class,
                                  "SELECT " + expr + " FROM %s");
    }

    // --- CASE nesting -----------------------------------------------------------------------

    @Test
    public void testNestedCaseAtLimitPreparesAndExecutes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 0)");

        // m nested CASEs produce a tree of depth m + 1; m = LIMIT - 1 sits exactly at the limit.
        String expr = nestedCase(LIMIT - 1);
        assertRows(execute("SELECT " + expr + " FROM %s"), row(0));
    }

    @Test
    public void testNestedCaseOnePastLimitIsRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        String expr = nestedCase(LIMIT);
        assertInvalidThrowMessage("nested too deeply", InvalidRequestException.class,
                                  "SELECT " + expr + " FROM %s");
    }

    // --- Helpers ----------------------------------------------------------------------------

    private static String nestedArithmetic(int additions)
    {
        StringBuilder sb = new StringBuilder("k");
        for (int i = 0; i < additions; i++)
            sb.append(" + 1");
        return sb.toString();
    }

    private static String nestedCase(int nesting)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < nesting; i++)
            sb.append("CASE WHEN k = 1 THEN 0 ELSE ");
        sb.append('0');
        for (int i = 0; i < nesting; i++)
            sb.append(" END");
        return sb.toString();
    }
}
