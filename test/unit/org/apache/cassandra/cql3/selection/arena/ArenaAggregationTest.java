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
package org.apache.cassandra.cql3.selection.arena;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.CqlTransformDeadline;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Adversarial tests for the arena aggregation path.
 *
 * <p>Every test here ACTIVATES the arena.  Activation needs three things together: the flag on, a
 * single-partition query (EQ on the full partition key), and an ORDER BY on a NON-clustering column
 * that is also in the SELECT list.  A test that omits any of these silently runs the on-heap path,
 * so its assertions prove nothing about the arena.  The prior suite made exactly that mistake.
 *
 * <p>The pool ({@link ArenaScratchPool}) is a program-lifetime singleton: it reads
 * {@code cassandra.cql.arena_aggregation.max_bytes} ONCE, at first use, and never resizes.  These
 * tests therefore never set max_bytes; that would fix the pool size for the whole JVM run and
 * corrupt later tests.  Only the per-query knobs (max_query_bytes, max_rows), read fresh on every
 * query, are lowered here.
 */
public class ArenaAggregationTest extends CQLTester
{
    @After
    public void teardown()
    {
        // Restore every arena property to its default.  Never touch max_bytes here: it is read once
        // at pool init and cannot be reset for the running JVM.
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.reset();
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.reset();
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.reset();
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.reset();
        CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS.reset();
        CqlTransformDeadline.forceExpiredForTest = false;
    }

    // ------------------------------------------------------------------------------------------------
    // Gate errors: HAVING and non-clustering ORDER BY with the flag off.
    // ------------------------------------------------------------------------------------------------

    /**
     * HAVING with the flag off throws the pinned InvalidRequestException that points at the flag.
     */
    @Test
    public void testHavingFlagOffError() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(false);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        assertThatThrownBy(() -> execute("SELECT pk, SUM(v) FROM %s WHERE pk = 1 GROUP BY pk HAVING SUM(v) > 10"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("HAVING clause is not supported when arena aggregation is disabled")
            .hasMessageContaining("cassandra.cql.arena_aggregation.enabled");
    }

    /**
     * HAVING with the flag ON is honestly rejected as unfinished, not silently run unfiltered.
     */
    @Test
    public void testHavingFlagOnNotYetSupported() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        assertThatThrownBy(() -> execute("SELECT pk, SUM(v) FROM %s WHERE pk = 1 GROUP BY pk HAVING SUM(v) > 10"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("HAVING is not yet supported");
    }

    /**
     * A non-clustering ORDER BY with the flag off still fails with the pinned clustering-only error.
     */
    @Test
    public void testNonClusteringOrderByFlagOffError() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(false);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("Order by is currently only supported on the clustered columns of the PRIMARY KEY, got v");
    }

    // ------------------------------------------------------------------------------------------------
    // Differential sort tests: arena order must match an on-heap sort using the SAME type comparator.
    // ------------------------------------------------------------------------------------------------

    /**
     * Ascending ORDER BY on a non-clustering int column through the arena.
     */
    @Test
    public void testArenaOrderByIntAscending() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(5, 1, 9, 3, 7, 1, 8, 2);
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        List<Object> expected = referenceSort(Int32Type.instance, values, false);

        assertThat(actual).isEqualTo(expected);
    }

    /**
     * Descending ORDER BY exercises the reversed compare path.
     */
    @Test
    public void testArenaOrderByIntDescending() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(5, 1, 9, 3, 7, 1, 8, 2);
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v DESC", 1);
        List<Object> expected = referenceSort(Int32Type.instance, values, true);

        assertThat(actual).isEqualTo(expected);
    }

    /**
     * Signed ints spanning zero.  A naive unsigned-byte compare of the raw 4-byte value would sort the
     * negatives (high bit set) ABOVE the positives; the byte-comparable encoding flips the sign bit so
     * the arena order matches Int32Type.compare (negatives first), ascending and descending.
     */
    @Test
    public void testArenaOrderBySignedIntsSpanningZero() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(3, -1, Integer.MIN_VALUE, 0, -128, Integer.MAX_VALUE, -5, 7);
        insertValues(values);

        List<Object> actualAsc = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        assertThat(actualAsc).isEqualTo(referenceSort(Int32Type.instance, values, false));

        List<Object> actualDesc = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v DESC", 1);
        assertThat(actualDesc).isEqualTo(referenceSort(Int32Type.instance, values, true));
    }

    /**
     * A column with NULLs.  NULL ordering must match the reference (null-first regardless of direction).
     */
    @Test
    public void testArenaOrderByWithNulls() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(4, null, 1, null, 3, 2);
        insertValues(values);

        List<Object> actualAsc = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        assertThat(actualAsc).isEqualTo(referenceSort(Int32Type.instance, values, false));

        List<Object> actualDesc = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v DESC", 1);
        assertThat(actualDesc).isEqualTo(referenceSort(Int32Type.instance, values, true));
    }

    /**
     * Varint values that span the 127/128 byte-length boundary.  A naive unsigned-byte compare would
     * misorder these; the arena must use IntegerType.compare.
     */
    @Test
    public void testArenaOrderByVarintTypeAware() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v varint, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(BigInteger.valueOf(127),
                                            BigInteger.valueOf(128),
                                            BigInteger.valueOf(255),
                                            BigInteger.valueOf(256),
                                            BigInteger.valueOf(-1),
                                            BigInteger.valueOf(-129),
                                            BigInteger.valueOf(1));
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        List<Object> expected = referenceSort(IntegerType.instance, values, false);

        assertThat(actual).isEqualTo(expected);
    }

    /**
     * Decimal values with differing scales.  Byte order does not match value order, so the arena
     * must use DecimalType.compare.
     */
    @Test
    public void testArenaOrderByDecimalTypeAware() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v decimal, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(new BigDecimal("1.5"),
                                            new BigDecimal("2.25"),
                                            new BigDecimal("0.5"),
                                            new BigDecimal("10.125"),
                                            new BigDecimal("2.5"),
                                            new BigDecimal("0.05"));
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v DESC", 1);
        List<Object> expected = referenceSort(DecimalType.instance, values, true);

        assertThat(actual).isEqualTo(expected);
    }

    // ------------------------------------------------------------------------------------------------
    // Capacity breaches: each must surface an InvalidRequestException naming the exact knob to raise.
    // ------------------------------------------------------------------------------------------------

    /**
     * Test I (row cap): more buffered rows than max_rows breaches; the error names max_rows.
     */
    @Test
    public void testCapacityBreachRowLimitNamesKnob() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(10);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        for (int i = 0; i < 50; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, i);

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.arena_aggregation.max_rows");
    }

    /**
     * G3 row-cap boundary, passing half: a partition of EXACTLY max_rows rows must materialize, not
     * breach.  The guard rejects the (max_rows + 1)th admitted row, so max_rows rows fit exactly.  This
     * pins the boundary that must NOT throw, the complement of {@link #testRowCapOneOverBoundaryFailsFastAndReleases}.
     */
    @Test
    public void testRowCapExactBoundaryPasses() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        final int maxRows = 12;
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(maxRows);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        // Exactly max_rows rows in the single partition, values shuffled so the sort really orders them.
        List<Object> values = Arrays.asList(50, 10, 90, 30, 70, 15, 80, 20, 60, 40, 25, 5);
        assertThat(values).hasSize(maxRows); // guard the fixture: the partition must be exactly at the cap
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        assertThat(actual).isEqualTo(referenceSort(Int32Type.instance, values, false));
    }

    /**
     * G3 row-cap boundary, failing half: one row past max_rows breaches AT ADMISSION, before the sort or
     * materialize stage.  The breach must surface an InvalidRequestException naming max_rows AND leave the
     * scratch pool fully free -- proving the over-cap query failed fast without committing (then leaking)
     * scratch.  This is the exact +1 boundary; {@link #testCapacityBreachRowLimitNamesKnob} only proves a
     * far-over partition breaches.
     */
    @Test
    public void testRowCapOneOverBoundaryFailsFastAndReleases() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        final int maxRows = 12;
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(maxRows);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        // One row past the cap: the (max_rows + 1)th admitted row trips the guard.
        for (int i = 0; i < maxRows + 1; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, i);

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.arena_aggregation.max_rows");

        // Fail-fast, not leak: the lease taken for the breached query is back in the pool.
        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();
        assertThat(stats.leasedBytes).isEqualTo(0L);
        assertThat(stats.freeBytes).isEqualTo(stats.totalBytes);
    }

    /**
     * G3 byte-cap release: a per-query byte-cap breach must also fail fast and return its lease.  The
     * byte guard, like the row guard, fires BEFORE the over-cap row is written, so no scratch is committed
     * for it; the pool must be fully free afterwards.  Complements
     * {@link #testCapacityBreachByteLimitNamesKnob} (which proves the knob name) with the release invariant.
     */
    @Test
    public void testByteCapBreachReleasesPool() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(1L); // rounds up to one 256 KiB block

        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");

        String wide = repeat('x', 2000);
        for (int i = 0; i < 1000; i++) // ~2 MB payload, exceeds the 256 KiB lease
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, wide);

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.arena_aggregation.max_query_bytes");

        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();
        assertThat(stats.leasedBytes).isEqualTo(0L);
        assertThat(stats.freeBytes).isEqualTo(stats.totalBytes);
    }

    /**
     * G4 transform timeout: when the arena in-memory transform (the sort and the materialize that run
     * after the read) exceeds its wall-clock cap, the query fails fast with an InvalidRequestException
     * naming the knob, and the scratch lease is returned so the pool is fully free.  The cap is armed
     * with a positive value and forced to expire, so the trip is deterministic no matter how fast the
     * small sort runs.
     */
    @Test
    public void testTransformTimeoutTripsAndReleasesPool() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS.setLong(100L); // armed; forced expiry below trips it
        CqlTransformDeadline.forceExpiredForTest = true;

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        for (int i = 0; i < 8; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, 8 - i);

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.transform_timeout_ms");

        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();
        assertThat(stats.leasedBytes).isEqualTo(0L);
        assertThat(stats.freeBytes).isEqualTo(stats.totalBytes);
    }

    /**
     * When the transform timeout is disabled (0), a normal arena ORDER BY runs unaffected, even with the
     * forced-expiry test hook set.  This pins that the disabled sentinel bypasses the deadline entirely.
     */
    @Test
    public void testTransformTimeoutDisabledRunsNormally() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_TRANSFORM_TIMEOUT_MS.setLong(0L); // disabled
        CqlTransformDeadline.forceExpiredForTest = true; // must be ignored while disabled

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 30)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 10)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 20)");

        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"),
                   row(2, 10),
                   row(3, 20),
                   row(1, 30));
    }

    /**
     * A max_rows greater than Integer.MAX_VALUE must saturate to Integer.MAX_VALUE, not wrap to a
     * negative int.  A negative cap would size the group-hash array negatively (NegativeArraySizeException)
     * or reject the very first row; instead a small ORDER BY must run normally.
     */
    @Test
    public void testMaxRowsAboveIntMaxSaturates() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        // 3_000_000_000 > Integer.MAX_VALUE (2_147_483_647); a narrowing (int) cast would wrap negative.
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setString("3000000000");

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        List<Object> values = Arrays.asList(5, 1, 9, 3, 7, 1, 8, 2);
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        List<Object> expected = referenceSort(Int32Type.instance, values, false);

        assertThat(actual).isEqualTo(expected);
    }

    /**
     * Test I (byte cap): projected payload larger than the per-query lease breaches; the error names
     * max_query_bytes.  max_query_bytes rounds up to a whole 256 KiB block, so ~2 MB of text overflows
     * a 1-byte (one-block) lease while staying well under the default row cap.
     */
    @Test
    public void testCapacityBreachByteLimitNamesKnob() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(1L); // rounds up to one 256 KiB block

        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");

        String wide = repeat('x', 2000);
        for (int i = 0; i < 1000; i++) // ~2 MB payload, exceeds the 256 KiB lease
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, wide);

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("cassandra.cql.arena_aggregation.max_query_bytes");
    }

    /**
     * Test J (release-on-exception): after a breach, the pool returns to fully free.  A leaked lease
     * would leave leasedBytes above zero and freeBytes below the total.
     */
    @Test
    public void testReleaseOnCapacityBreach() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(10);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        for (int i = 0; i < 50; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, i);

        assertThatThrownBy(() -> execute("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v"))
            .isInstanceOf(InvalidRequestException.class);

        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();
        assertThat(stats.leasedBytes).isEqualTo(0L); // no leaked lease
        assertThat(stats.freeBytes).isEqualTo(stats.totalBytes); // run returned
    }

    // ------------------------------------------------------------------------------------------------
    // Test K: large payload (> 64 KB) spanning multiple blocks; order must still match.
    // ------------------------------------------------------------------------------------------------

    /**
     * A single-partition ORDER BY whose projected payload far exceeds 64 KB: 400 rows of ~258-byte
     * text.  The payload spans several off-heap blocks and the sort permutes an on-heap order index,
     * so the sort order must still match a UTF8Type reference sort exactly.
     */
    @Test
    public void testArenaOrderByLargePayloadTextTypeAware() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");

        Random rnd = new Random(42);
        List<Object> values = new ArrayList<>(400);
        for (int i = 0; i < 400; i++)
        {
            StringBuilder sb = new StringBuilder(258);
            // A pseudo-random 8-digit prefix so the sorted order differs from insertion order.
            sb.append(String.format("%08d", rnd.nextInt(100000000)));
            for (int j = 0; j < 250; j++)
                sb.append((char) ('a' + rnd.nextInt(26)));
            values.add(sb.toString());
        }
        insertValues(values);

        List<Object> actual = orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1);
        List<Object> expected = referenceSort(UTF8Type.instance, values, false);

        assertThat(actual).isEqualTo(expected);
    }

    // ------------------------------------------------------------------------------------------------
    // Test L: concurrent multi-query isolation across the shared pool.
    // ------------------------------------------------------------------------------------------------

    /**
     * Many arena ORDER BY queries run in parallel against the shared pool.  A small per-query cap
     * makes every lease a few blocks, so all of them coexist and the free list is exercised hard.
     * Each partition holds a disjoint value range, so a leaked or cross-contaminated row from another
     * lease shows up as a wrong value or wrong count, not a coincidental match.
     */
    @Test
    public void testConcurrentQueryIsolation() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(1048576L); // 1 MB per query -> four 256 KiB blocks each

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        final int partitions = 16;
        final int rowsPerPartition = 120;

        for (int p = 0; p < partitions; p++)
        {
            List<Integer> vals = new ArrayList<>(rowsPerPartition);
            for (int i = 0; i < rowsPerPartition; i++)
                vals.add(p * 100000 + i); // disjoint range per partition
            Collections.shuffle(vals, new Random(p));
            for (int i = 0; i < rowsPerPartition; i++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", p, i, vals.get(i));
        }

        final String table = KEYSPACE + '.' + currentTable();
        final int iterations = 40;
        final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());

        for (int iter = 0; iter < iterations && failures.isEmpty(); iter++)
        {
            final CountDownLatch start = new CountDownLatch(1);
            List<Thread> workers = new ArrayList<>(partitions);
            for (int p = 0; p < partitions; p++)
            {
                final int partition = p;
                Thread t = new Thread(() -> {
                    try
                    {
                        start.await();
                        String q = "SELECT ck, v FROM " + table + " WHERE pk = " + partition + " ORDER BY v";
                        Object[][] rows = getRows(execute(q));
                        List<Object> actual = new ArrayList<>(rows.length);
                        for (Object[] row : rows)
                            actual.add(row[1]);

                        List<Object> expected = new ArrayList<>(rowsPerPartition);
                        for (int i = 0; i < rowsPerPartition; i++)
                            expected.add(partition * 100000 + i);

                        if (!actual.equals(expected))
                            failures.add(new AssertionError("partition " + partition
                                                            + " cross-contaminated: expected " + expected
                                                            + " got " + actual));
                    }
                    catch (Throwable th)
                    {
                        failures.add(th);
                    }
                });
                workers.add(t);
                t.start();
            }

            start.countDown(); // release every worker at once for real contention
            for (Thread t : workers)
                t.join();
        }

        assertThat(failures).isEmpty();

        // Every lease must have been returned once the queries finish.
        ArenaScratchPool.PoolStats stats = ArenaScratchPool.getInstance().getStats();
        assertThat(stats.leasedBytes).isEqualTo(0L);
    }

    // ------------------------------------------------------------------------------------------------
    // Test M: large pre-sorted and reverse-sorted input; introsort must not degrade or overflow.
    // ------------------------------------------------------------------------------------------------

    /**
     * Tens of thousands of rows inserted in already-sorted and, separately, reverse-sorted key order:
     * the worst case for a naive fixed-pivot quicksort.  The introsort (median-of-three pivot,
     * heapsort fallback) must complete without a StackOverflowError and return the correct order.
     */
    @Test
    public void testLargePreSortedInput() throws Throwable
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");

        final int n = 20000;

        for (int i = 0; i < n; i++) // pk=1: ascending insertion order
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, i);
        for (int i = 0; i < n; i++) // pk=2: reverse insertion order
            execute("INSERT INTO %s (pk, ck, v) VALUES (2, ?, ?)", i, n - 1 - i);

        List<Object> ascExpected = new ArrayList<>(n);
        for (int i = 0; i < n; i++)
            ascExpected.add(i);

        assertThat(orderByColumn("SELECT ck, v FROM %s WHERE pk = 1 ORDER BY v", 1)).isEqualTo(ascExpected);
        assertThat(orderByColumn("SELECT ck, v FROM %s WHERE pk = 2 ORDER BY v", 1)).isEqualTo(ascExpected);
    }

    // ------------------------------------------------------------------------------------------------
    // Multi-column key: text ASC then int DESC, with nulls in both columns.
    // ------------------------------------------------------------------------------------------------

    /**
     * Drive the REAL comparator over a multi-column key through {@link ArenaAggregationOperator#sortSyntheticRows}:
     * column 0 is text ASC, column 1 is int DESC (reversed), and both columns carry nulls.  This
     * exercises the parts single-column CQL tests miss: null-first tie-breaking on a non-leading
     * column, a reversed column, and equal-key rows.  The order must match a reference java sort that
     * mirrors {@link ArenaRowComparator} exactly (null-first per column, reversal by argument swap).
     */
    @Test
    public void testMultiColumnKeyTextAscIntDescWithNulls()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        // (text, int) pairs, with duplicates and nulls in both positions.
        Object[][] pairs = {
            { "banana", 3 },   { "apple", null }, { null, 5 },     { "apple", 2 },
            { "apple", 10 },   { null, null },    { "banana", null }, { "cherry", 1 },
            { null, 7 },       { "banana", 3 },
        };

        List<List<byte[]>> rows = new ArrayList<>(pairs.length);
        for (Object[] p : pairs)
        {
            byte[] c0 = p[0] == null ? null : toBytes(UTF8Type.instance.decompose((String) p[0]));
            byte[] c1 = p[1] == null ? null : toBytes(Int32Type.instance.decompose((Integer) p[1]));
            rows.add(Arrays.asList(c0, c1));
        }

        ArenaOperatorPlan plan = ArenaOperatorPlan.forSort(Arrays.asList(0, 1),
                                                           Arrays.asList(UTF8Type.instance, Int32Type.instance),
                                                           Arrays.asList(false, true)); // col0 ASC, col1 DESC

        List<List<byte[]>> sorted = ArenaAggregationOperator.sortSyntheticRows(rows, 2, plan, 0);

        // Decode the real output back to (String, Integer) pairs for comparison.
        List<List<Object>> actual = new ArrayList<>(sorted.size());
        for (List<byte[]> row : sorted)
        {
            Object v0 = row.get(0) == null ? null : UTF8Type.instance.compose(ByteBuffer.wrap(row.get(0)));
            Object v1 = row.get(1) == null ? null : Int32Type.instance.compose(ByteBuffer.wrap(row.get(1)));
            actual.add(Arrays.asList(v0, v1));
        }

        // Reference sort mirroring ArenaRowComparator: null-first per column, reversal by arg swap.
        List<List<Object>> expected = new ArrayList<>();
        for (Object[] p : pairs)
            expected.add(Arrays.asList(p[0], p[1]));
        expected.sort((a, b) -> {
            int c = nullFirst(UTF8Type.instance, (String) a.get(0), (String) b.get(0), false);
            if (c != 0)
                return c;
            return nullFirst(Int32Type.instance, (Integer) a.get(1), (Integer) b.get(1), true);
        });

        assertThat(actual).isEqualTo(expected);
    }

    /**
     * Compare two decoded values with the comparator's rule: null-first (never flipped by direction),
     * else the type comparator with reversal applied by argument swap.
     */
    @SuppressWarnings("unchecked")
    private static int nullFirst(AbstractType<?> type, Object a, Object b, boolean reversed)
    {
        if (a == null && b == null)
            return 0;
        if (a == null)
            return -1;
        if (b == null)
            return 1;
        AbstractType<Object> t = (AbstractType<Object>) type;
        ByteBuffer ba = t.decompose(a);
        ByteBuffer bb = t.decompose(b);
        return reversed ? t.compare(bb, ba) : t.compare(ba, bb);
    }

    private static byte[] toBytes(ByteBuffer bb)
    {
        byte[] out = new byte[bb.remaining()];
        bb.duplicate().get(out);
        return out;
    }

    // ------------------------------------------------------------------------------------------------
    // Bounded top-K: ORDER BY ... LIMIT k with a small k must select exactly the k smallest rows in
    // ascending order, identical to a full sort truncated to k.
    // ------------------------------------------------------------------------------------------------

    /**
     * A few thousand rows with a UNIQUE int key and a small LIMIT, driven through
     * {@link ArenaAggregationOperator#sortSyntheticRows} so the top-K path (small limit relative to
     * row count) is engaged.  With a total order and no ties the result must be BYTE-IDENTICAL to a
     * full java sort truncated to k: same k rows, same order, same bytes.
     */
    @Test
    public void testTopKUniqueKeyByteIdenticalToFullSort()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        final int n = 3000;
        final int k = 50;

        // Unique values 0..n-1, shuffled so sorted order differs from append order.
        List<Integer> vals = new ArrayList<>(n);
        for (int i = 0; i < n; i++)
            vals.add(i);
        Collections.shuffle(vals, new Random(7));

        List<List<byte[]>> rows = new ArrayList<>(n);
        for (int v : vals)
            rows.add(Arrays.asList(toBytes(Int32Type.instance.decompose(v))));

        List<List<byte[]>> topK = ArenaAggregationOperator.sortSyntheticRows(rows, 1,
                                                                             ArenaOperatorPlan.forSort(Arrays.asList(0),
                                                                                                       Arrays.asList(Int32Type.instance),
                                                                                                       Arrays.asList(false)),
                                                                             k);

        // Reference: full sort of the same rows by col0 ascending, truncated to k.
        List<List<byte[]>> reference = new ArrayList<>(rows);
        reference.sort((a, b) -> Int32Type.instance.compare(ByteBuffer.wrap(a.get(0)), ByteBuffer.wrap(b.get(0))));
        reference = new ArrayList<>(reference.subList(0, k));

        assertThat(topK).hasSize(k);
        for (int i = 0; i < k; i++)
            assertThat(topK.get(i).get(0)).isEqualTo(reference.get(i).get(0)); // byte-identical
    }

    /**
     * Top-K with a REVERSED (DESC) column and NULLs.  The result must be a valid ORDER BY result: the
     * k smallest per the comparator (null-first, reversed by argument swap) in non-decreasing order,
     * matching a reference java sort truncated to k.
     */
    @Test
    public void testTopKReversedColumnWithNulls()
    {
        CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);

        final int k = 8;

        // Unique non-null values plus several nulls; nulls sort first regardless of direction.
        Integer[] source = { 40, null, 10, 90, null, 30, 70, null, 20, 60, 80, 50, null, 100 };

        List<List<byte[]>> rows = new ArrayList<>(source.length);
        for (Integer v : source)
            rows.add(Arrays.asList(v == null ? null : toBytes(Int32Type.instance.decompose(v))));

        List<List<byte[]>> topK = ArenaAggregationOperator.sortSyntheticRows(rows, 1,
                                                                             ArenaOperatorPlan.forSort(Arrays.asList(0),
                                                                                                       Arrays.asList(Int32Type.instance),
                                                                                                       Arrays.asList(true)), // DESC
                                                                             k);

        // Reference mirroring ArenaRowComparator: null-first, reversal by argument swap; truncate to k.
        List<Integer> refVals = new ArrayList<>(Arrays.asList(source));
        refVals.sort((a, b) -> nullFirst(Int32Type.instance, a, b, true));
        List<Object> expected = new ArrayList<>(refVals.subList(0, k));

        List<Object> actual = new ArrayList<>(k);
        for (List<byte[]> row : topK)
            actual.add(row.get(0) == null ? null : Int32Type.instance.compose(ByteBuffer.wrap(row.get(0))));

        assertThat(actual).isEqualTo(expected);
    }

    // ------------------------------------------------------------------------------------------------
    // Helpers.
    // ------------------------------------------------------------------------------------------------

    /**
     * Insert one row per value into partition pk=1, one clustering key per row so nothing is
     * overwritten.  A null value leaves the column unset.
     */
    private void insertValues(List<Object> values) throws Throwable
    {
        for (int i = 0; i < values.size(); i++)
        {
            Object v = values.get(i);
            if (v == null)
                execute("INSERT INTO %s (pk, ck) VALUES (1, ?)", i);
            else
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", i, v);
        }
    }

    /**
     * Run a query and return the values of the given result column, in result order.
     */
    private List<Object> orderByColumn(String query, int columnIndex) throws Throwable
    {
        Object[][] rows = getRows(execute(query));
        List<Object> out = new ArrayList<>(rows.length);
        for (Object[] row : rows)
            out.add(row[columnIndex]);
        return out;
    }

    /**
     * On-heap reference sort that mirrors ArenaRowComparator exactly: null-first (never flipped by
     * direction), then the type comparator with reversal applied by argument swap.
     */
    @SuppressWarnings("unchecked")
    private static List<Object> referenceSort(AbstractType<?> type, List<Object> values, boolean reversed)
    {
        AbstractType<Object> t = (AbstractType<Object>) type;
        List<ByteBuffer> buffers = new ArrayList<>(values.size());
        for (Object v : values)
            buffers.add(v == null ? null : t.decompose(v));

        buffers.sort((a, b) -> {
            if (a == null && b == null)
                return 0;
            if (a == null)
                return -1;
            if (b == null)
                return 1;
            return reversed ? t.compare(b, a) : t.compare(a, b);
        });

        List<Object> out = new ArrayList<>(buffers.size());
        for (ByteBuffer bb : buffers)
            out.add(bb == null ? null : t.compose(bb));
        return out;
    }

    /**
     * Build a string of {@code count} copies of {@code c}.  Avoids String.repeat so the value is
     * obvious at the call site.
     */
    private static String repeat(char c, int count)
    {
        char[] chars = new char[count];
        Arrays.fill(chars, c);
        return new String(chars);
    }
}
