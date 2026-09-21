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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Burn test for the resident (in-window) arena ORDER BY sort.
 *
 * <p>Project rule (CLAUDE.md, "Testing / In Tree"): a performance feature needs a burn test that is
 * configurable to any row count and runs at least 100K rows.  This test drives the SAME arena sort
 * path the ORDER BY query path drives -- {@link ArenaAggregationOperator#sortSyntheticRows}, which
 * buffers through the real {@link ArenaRowBuffer#appendRow}, sorts with the real
 * {@code ArenaRowComparator} (its off-heap ByteComparable sort index and packed 8-byte prefix), and
 * materializes with the real {@code extractRow}.  It skips only CQL parse/execute and projection, so
 * the buffer + compare + sort is exactly the production code.
 *
 * <p>Row count is configurable via {@code cassandra.test.arena_burn_rows} (default 100_000).  Push it
 * to millions from the command line, for example
 * {@code -Dcassandra.test.arena_burn_rows=1000000}.
 *
 * <p>The whole run is sized to fit resident in one off-heap window (the fast path under test).  The
 * window and the committed ceiling are set from the requested row count in {@link #sizeArenaForBurn()}
 * BEFORE the pool is first used, the same way {@code ArenaScratchPoolBackpressureTest} sizes its pool.
 * The pool is a JVM-lifetime singleton that reads these once, so this test relies on the per-class
 * test fork; it must not share a JVM with a differently sized arena test.
 *
 * <p>Correctness oracle: the arena order must EXACTLY equal a reference sort that uses each column's
 * {@link AbstractType#compare} (the ground truth), with the same rules the comparator follows --
 * null-first per column (never flipped by direction) and per-column reversal applied by argument swap.
 * The test also checks every adjacent pair of the arena output is {@code <=} under that same rule.
 * This proves the byte-comparable resident sort is correct at scale, not just at a handful of rows.
 */
public class ArenaResidentSortBurnTest extends CQLTester
{
    private static final Logger logger = LoggerFactory.getLogger(ArenaResidentSortBurnTest.class);

    // Row count knob.  Default 100_000 per the project rule; overridable on the command line.
    private static final int ROWS = Integer.getInteger("cassandra.test.arena_burn_rows", 100_000);

    // 256 KiB placement granularity, mirrors ArenaScratchPool.BLOCK_SIZE; used only to round the window.
    private static final long BLOCK_SIZE = 256L * 1024L;

    // Longest text value produced, so the per-row byte budget is a true worst case.
    private static final int MAX_TEXT_LEN = 40;

    // A small distinct set per column forces heavy duplicate (prefix-tie) keys, so the full-key
    // tie-break path in the comparator runs often, not just the fast 8-byte prefix compare.
    private static final int INT_KEY_SPREAD = 51;   // values in [-25, 25]
    private static final int INT_KEY_OFFSET = 25;
    private static final int NULL_PERCENT = 5;      // ~5% of each column is null

    @BeforeClass
    public static void sizeArenaForBurn()
    {
        // Worst-case bytes for one 3-column row: each column carries a 4-byte length prefix; the two
        // ints add 4 data bytes each and the text adds up to MAX_TEXT_LEN.  Add the 12-byte off-heap
        // sort-index entry (8-byte prefix + 4-byte pointer) that grows down from the window top.
        long perRowBytes = (4L + 4L)              // col0 int
                           + (4L + MAX_TEXT_LEN)  // col1 text
                           + (4L + 4L)            // col2 int
                           + ArenaRowBuffer.INDEX_ENTRY_BYTES;

        // 30% headroom for block-boundary padding, then round up to a whole block.  Floor at 8 MiB so a
        // tiny row count still gets a sane window.
        long raw = Math.max(8L * 1024 * 1024, (long) (perRowBytes * (long) ROWS * 13 / 10));
        long window = ((raw + BLOCK_SIZE - 1) / BLOCK_SIZE) * BLOCK_SIZE;

        // One window must fit under the committed ceiling; a single resident sort commits up to the
        // window.  Set the ceiling equal to the window and keep the reservation to two windows.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(window);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(window);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(2);
        // The per-query cap and row cap must both clear the whole run so nothing overflows.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(window);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(ROWS + 16);

        logger.info("Arena resident-sort burn: {} rows, window {} bytes ({} MiB), per-row worst case {} bytes",
                    ROWS, window, window / (1024 * 1024), perRowBytes);
    }

    /**
     * Sort {@code ROWS} rows by (int ASC, text ASC, int DESC) through the resident arena sort and check
     * the order matches the type-comparator ground truth exactly.
     *
     * <p>The keys stress the ByteComparable path deliberately:
     * <ul>
     *   <li>col0 is a signed int spanning negatives and positives (with {@code MIN_VALUE},
     *       {@code MAX_VALUE}, and 0), so the sign-bit flip in the byte-comparable encoding is exercised;</li>
     *   <li>col1 is variable-length text over a small alphabet, so text keys of differing length compare
     *       correctly;</li>
     *   <li>col2 is a reversed (DESC) int, so the value-byte inversion path runs;</li>
     *   <li>every column draws from a small distinct set, so duplicate leading keys are common and the
     *       full-key tie-break (past the 8-byte prefix) runs on most rows;</li>
     *   <li>each column is ~5% null, so null-first ordering runs on a non-leading column too.</li>
     * </ul>
     */
    @Test
    public void residentSortMatchesTypeComparatorAtScale()
    {
        final AbstractType<?> intType = Int32Type.instance;
        final AbstractType<?> textType = UTF8Type.instance;

        // Deterministic generation: a fixed seed keyed by row count reproduces a failure exactly.
        Random rnd = new Random(0xB0A711L ^ ROWS);

        // Keep the original decoded triples for the reference sort, and the encoded rows for the arena.
        List<Object[]> source = new ArrayList<>(ROWS);
        List<List<byte[]>> rows = new ArrayList<>(ROWS);
        for (int i = 0; i < ROWS; i++)
        {
            Integer c0 = nextInt(rnd);
            String c1 = nextText(rnd);
            Integer c2 = nextInt(rnd);
            source.add(new Object[]{ c0, c1, c2 });

            byte[] b0 = c0 == null ? null : toBytes(Int32Type.instance.decompose(c0));
            byte[] b1 = c1 == null ? null : toBytes(UTF8Type.instance.decompose(c1));
            byte[] b2 = c2 == null ? null : toBytes(Int32Type.instance.decompose(c2));
            rows.add(Arrays.asList(b0, b1, b2));
        }

        ArenaOperatorPlan plan = ArenaOperatorPlan.forSort(Arrays.asList(0, 1, 2),
                                                           Arrays.asList(intType, textType, intType),
                                                           Arrays.asList(false, false, true)); // col2 DESC

        long startNanos = System.nanoTime();
        List<List<byte[]>> sorted = ArenaAggregationOperator.sortSyntheticRows(rows, 3, plan, 0);
        long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
        logger.info("Arena resident sort of {} rows took {} ms", ROWS, elapsedMs);

        // No row is dropped or duplicated.
        assertThat(sorted).hasSize(ROWS);

        // Decode the arena output back to triples for comparison.
        List<Object[]> actual = new ArrayList<>(sorted.size());
        for (List<byte[]> row : sorted)
        {
            Integer v0 = row.get(0) == null ? null : Int32Type.instance.compose(ByteBuffer.wrap(row.get(0)));
            String v1 = row.get(1) == null ? null : UTF8Type.instance.compose(ByteBuffer.wrap(row.get(1)));
            Integer v2 = row.get(2) == null ? null : Int32Type.instance.compose(ByteBuffer.wrap(row.get(2)));
            actual.add(new Object[]{ v0, v1, v2 });
        }

        // Ground-truth reference sort: same rows, same rules as ArenaRowComparator.
        List<Object[]> expected = new ArrayList<>(source);
        expected.sort(ArenaResidentSortBurnTest::compareTriple);

        // Every adjacent pair of the arena output is ordered under the same rule.  This catches a local
        // inversion even if a set-equality check somehow passed.
        for (int i = 1; i < actual.size(); i++)
            assertThat(compareTriple(actual.get(i - 1), actual.get(i)))
                .as("arena output pair %d..%d out of order", i - 1, i)
                .isLessThanOrEqualTo(0);

        // The whole sequence equals the reference exactly.  Tied rows are byte-identical (all three
        // columns are the key), so an unstable arena sort and a stable reference sort still agree on the
        // decoded values.
        assertThat(decodeAll(actual))
            .as("arena order must equal the type-comparator reference order")
            .isEqualTo(decodeAll(expected));
    }

    // --------------------------------------------------------------------------------------------
    // Generators.
    // --------------------------------------------------------------------------------------------

    /**
     * Draw a signed int from a small set: mostly [-25, 25] to force duplicates, occasionally the extreme
     * boundary values and 0, and ~5% null.  Never an empty (length-0) int: an empty fixed-length numeric
     * is a known accepted divergence in the encoder and is not valid data.
     */
    private static Integer nextInt(Random rnd)
    {
        if (rnd.nextInt(100) < NULL_PERCENT)
            return null;
        int pick = rnd.nextInt(60);
        if (pick == 0)
            return Integer.MIN_VALUE;
        if (pick == 1)
            return Integer.MAX_VALUE;
        if (pick == 2)
            return 0;
        return rnd.nextInt(INT_KEY_SPREAD) - INT_KEY_OFFSET;
    }

    /**
     * Draw a text value of length 1..MAX_TEXT_LEN over a small alphabet (so leading bytes tie often), or
     * ~5% null.
     */
    private static String nextText(Random rnd)
    {
        if (rnd.nextInt(100) < NULL_PERCENT)
            return null;
        int len = 1 + rnd.nextInt(MAX_TEXT_LEN);
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++)
            sb.append((char) ('a' + rnd.nextInt(6))); // alphabet 'a'..'f'
        return sb.toString();
    }

    // --------------------------------------------------------------------------------------------
    // Reference comparator, mirroring ArenaRowComparator exactly.
    // --------------------------------------------------------------------------------------------

    /**
     * Compare two (int, text, int-DESC) triples with the comparator's rules: null-first per column
     * (never flipped by direction), else the type comparator with reversal applied by argument swap.
     */
    private static int compareTriple(Object[] a, Object[] b)
    {
        int c = nullFirst(Int32Type.instance, (Integer) a[0], (Integer) b[0], false);
        if (c != 0)
            return c;
        c = nullFirst(UTF8Type.instance, (String) a[1], (String) b[1], false);
        if (c != 0)
            return c;
        return nullFirst(Int32Type.instance, (Integer) a[2], (Integer) b[2], true); // col2 DESC
    }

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

    private static List<List<Object>> decodeAll(List<Object[]> triples)
    {
        List<List<Object>> out = new ArrayList<>(triples.size());
        for (Object[] t : triples)
            out.add(Arrays.asList(t));
        return out;
    }

    private static byte[] toBytes(ByteBuffer bb)
    {
        byte[] out = new byte[bb.remaining()];
        bb.duplicate().get(out);
        return out;
    }
}
