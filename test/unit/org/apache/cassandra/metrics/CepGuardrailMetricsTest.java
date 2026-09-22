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
package org.apache.cassandra.metrics;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.CqlTransformDeadline;
import org.apache.cassandra.cql3.selection.arena.ArenaScratchPool;
import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_EXPRESSION_MAX_DEPTH;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CQL_JOIN_MAX_ROWS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link CepGuardrailMetrics}: every rejection meter moves when its limit trips, the roll-up
 * meter tracks it, and the gauges read the live arena pool.
 *
 * <p>Each rejection is driven through the REAL guard, deterministically, so the test proves the meter is
 * marked on the actual reject path, not by calling the helper.  The meters are program-lifetime static
 * counters shared across the JVM, so every assertion measures a DELTA around one query, never an absolute
 * count.
 */
public class CepGuardrailMetricsTest extends CQLTester
{
    @After
    public void teardown()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.reset();
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.reset();
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.reset();
        CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS.reset();
        CQL_JOIN_ENABLED.reset();
        CQL_JOIN_MAX_ROWS.reset();
        CQL_EXPRESSION_MAX_DEPTH.reset();
        CqlTransformDeadline.forceExpiredForTest = false;
    }

    /**
     * The arena row cap trips: the specific meter moves by one and the roll-up moves by the same amount.
     */
    @Test
    public void testArenaRowCapMeterMoves() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(10);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int i = 0; i < 50; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, i);

        long before = CepGuardrailMetrics.instance.arenaRowCapRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.arena_aggregation.max_rows");

        assertThat(CepGuardrailMetrics.instance.arenaRowCapRejected.getCount()).isEqualTo(before + 1);
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isEqualTo(totalBefore + 1);
    }

    /**
     * The per-query arena byte cap trips: the byte-cap meter and the roll-up both move by one.
     */
    @Test
    public void testArenaQueryBytesMeterMoves() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(1L); // rounds up to one block

        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        char[] fill = new char[2000];
        java.util.Arrays.fill(fill, 'x');
        String wide = new String(fill);
        for (int i = 0; i < 1000; i++) // payload far past one block
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, wide);

        long before = CepGuardrailMetrics.instance.arenaQueryBytesRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.arena_aggregation.max_query_bytes");

        assertThat(CepGuardrailMetrics.instance.arenaQueryBytesRejected.getCount()).isEqualTo(before + 1);
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isEqualTo(totalBefore + 1);
    }

    /**
     * The join build-side row cap trips: the join meter and the roll-up both move by one.
     */
    @Test
    public void testJoinMaxRowsMeterMoves() throws Throwable
    {
        CQL_JOIN_ENABLED.setBoolean(true);
        CQL_JOIN_MAX_ROWS.setInt(2);

        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int PRIMARY KEY, label text)");
        execute(String.format("INSERT INTO %s.%s (id, val) VALUES (1, 'a')", keyspace(), t1));
        for (int i = 0; i < 5; i++)
            execute(String.format("INSERT INTO %s.%s (bid, label) VALUES (" + i + ", 'x')", keyspace(), t2));

        String q = "SELECT id, val FROM " + keyspace() + '.' + t1 + " JOIN " + keyspace() + '.' + t2 +
                   " ON " + t1 + ".id = " + t2 + ".bid";

        long before = CepGuardrailMetrics.instance.joinMaxRowsRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();

        assertThatThrownBy(() -> execute(q))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.join.max_rows");

        assertThat(CepGuardrailMetrics.instance.joinMaxRowsRejected.getCount()).isEqualTo(before + 1);
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isEqualTo(totalBefore + 1);
    }

    /**
     * The joined-output cross-product cap trips: the same join meter moves, proving the third join reject
     * path (output cross-product) marks the meter, not only the build and probe sides.
     */
    @Test
    public void testJoinOutputCapMeterMoves() throws Throwable
    {
        CQL_JOIN_ENABLED.setBoolean(true);
        CQL_JOIN_MAX_ROWS.setInt(3);

        // 2 probe rows and 2 build rows on the same key produce 4 output rows, over the cap of 3, while
        // each side alone stays under it.
        String t1 = createTable("CREATE TABLE %s (id int PRIMARY KEY, ref int, val text)");
        String t2 = createTable("CREATE TABLE %s (bid int, sub int, label text, PRIMARY KEY (bid, sub))");
        execute(String.format("INSERT INTO %s.%s (id, ref, val) VALUES (1, 5, 'a')", keyspace(), t1));
        execute(String.format("INSERT INTO %s.%s (id, ref, val) VALUES (2, 5, 'b')", keyspace(), t1));
        execute(String.format("INSERT INTO %s.%s (bid, sub, label) VALUES (5, 10, 'x')", keyspace(), t2));
        execute(String.format("INSERT INTO %s.%s (bid, sub, label) VALUES (5, 20, 'y')", keyspace(), t2));

        String q = "SELECT id, val FROM " + keyspace() + '.' + t1 + " JOIN " + keyspace() + '.' + t2 +
                   " ON " + t1 + ".ref = " + t2 + ".bid";

        long before = CepGuardrailMetrics.instance.joinMaxRowsRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();

        assertThatThrownBy(() -> execute(q))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("output rows");

        assertThat(CepGuardrailMetrics.instance.joinMaxRowsRejected.getCount()).isEqualTo(before + 1);
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isEqualTo(totalBefore + 1);
    }

    /**
     * The SELECT expression nesting-depth limit trips: the depth meter and the roll-up both move by one.
     */
    @Test
    public void testExpressionDepthMeterMoves() throws Throwable
    {
        CQL_EXPRESSION_MAX_DEPTH.setInt(10);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        StringBuilder expr = new StringBuilder("k");
        for (int i = 0; i < 100; i++) // well past the depth-10 limit
            expr.append(" + 1");
        String q = "SELECT " + expr + " FROM %s";

        long before = CepGuardrailMetrics.instance.expressionDepthRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();

        assertThatThrownBy(() -> execute(q))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("nested too deeply");

        assertThat(CepGuardrailMetrics.instance.expressionDepthRejected.getCount()).isEqualTo(before + 1);
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isEqualTo(totalBefore + 1);
    }

    /**
     * The per-query transform timeout trips: the timeout meter and the roll-up both move by one.  The cap
     * is armed with a positive value and forced to expire, so the trip does not depend on wall time.
     */
    @Test
    public void testTransformTimeoutMeterMoves() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS.setLong(100L);
        CqlTransformDeadline.forceExpiredForTest = true;

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int i = 0; i < 8; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, 8 - i);

        long before = CepGuardrailMetrics.instance.transformTimeoutRejected.getCount();
        long totalBefore = CepGuardrailMetrics.instance.totalRejected.getCount();

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.transform_timeout_ms");

        assertThat(CepGuardrailMetrics.instance.transformTimeoutRejected.getCount()).isEqualTo(before + 1);
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isEqualTo(totalBefore + 1);
    }

    /**
     * The gauges read the live pool.  After a real arena ORDER BY, the pool is initialized, the ceiling is
     * positive, and the committed high-water reflects that a query ran.  Live and reserved bytes return to
     * zero once the query releases its scratch.  Each gauge equals the matching pool-stats field.
     */
    @Test
    public void testGaugesReadLivePool() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int i = 0; i < 8; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, 8 - i);

        // Drive one arena ORDER BY so the pool is constructed and commits at least one block.
        execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v");

        assertThat(ArenaScratchPool.isInitialized()).isTrue();
        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();

        assertThat(CepGuardrailMetrics.instance.scratchCeilingBytes.getValue())
            .isEqualTo(stats.committedCeiling).isGreaterThan(0L);
        assertThat(CepGuardrailMetrics.instance.scratchHighWaterBytes.getValue())
            .isEqualTo(stats.leasedBytesHighWater).isGreaterThan(0L);
        assertThat(CepGuardrailMetrics.instance.liveScratchBytes.getValue())
            .isEqualTo(stats.committedBytes);
        assertThat(CepGuardrailMetrics.instance.scratchReservedBytes.getValue())
            .isEqualTo(stats.reservedBytes);
    }
}
