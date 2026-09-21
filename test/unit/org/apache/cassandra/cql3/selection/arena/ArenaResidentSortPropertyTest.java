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
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.harry.ColumnSpec;
import org.apache.cassandra.harry.gen.EntropySource;
import org.apache.cassandra.harry.gen.Generator;
import org.apache.cassandra.harry.gen.TypeAdapters;
import org.apache.cassandra.harry.gen.rng.PcgRSUFast;
import org.apache.cassandra.utils.Hex;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Property test for the resident arena ORDER BY sort, driven by Harry's schema/type/value generators.
 *
 * <p>This extends {@link ArenaResidentSortBurnTest} from ONE hand-built (int, text, int-DESC) case to a
 * GENERATED CORPUS: each iteration builds a random schema (random column count, random supported types,
 * random per-column reversal, a random subset chosen as the sort key) and random typed rows drawn from a
 * small per-column value pool with injected nulls, then runs them through the real arena sort
 * ({@link ArenaAggregationOperator#sortSyntheticRows}, which buffers through {@link ArenaRowBuffer},
 * compares with {@link ArenaRowComparator}'s off-heap ByteComparable index, and materializes with
 * {@code extractRow}) and checks the result against an independent {@link AbstractType}-based oracle.
 *
 * <p><b>Why Harry generators + an oracle, not full Harry model-checking.</b> The unit under test is a
 * pure in-memory sort buffer, not a distributed store: it has no cluster, no mutation history, and no
 * read path to model.  Harry's full model checker exists to reconcile a sequence of writes and reads
 * against a running SUT; standing that up for an in-process sort would add a database's worth of
 * machinery around a comparator.  So this test uses Harry's value/type generators (the part that fits)
 * directly and supplies its own oracle: {@link AbstractType#compare} with the SAME rules the comparator
 * follows (null-first per column, per-column reversal by argument swap).  If the two ever diverge, the
 * arena sort is wrong.
 *
 * <p><b>What each check catches.</b>
 * <ul>
 *   <li>Full-sort branch (limit 0, introsort): the arena output is the same MULTISET of rows as the
 *       input (no drop, no duplicate) AND every adjacent pair is ordered under the oracle key comparator.
 *       Catches a comparator sign flip, a bad reversal, a lost/duplicated row, or a broken prefix
 *       tie-break.</li>
 *   <li>Top-K branch (0 &lt; limit &lt; rows, bounded max-heap): the KEY multiset of the returned rows
 *       equals the key multiset of the oracle's k smallest, and the returned rows are ordered.  Catches a
 *       wrong heap comparison or eviction in {@code selectTopK}, which the full sort does not exercise.</li>
 * </ul>
 * A small distinct value pool per column forces frequent prefix ties, so the full-key tie-break past the
 * 8-byte packed prefix runs on most rows, and a narrow generated key exercises the reversal and
 * null-first paths on non-leading columns.
 *
 * <p>Counts are modest by default so the normal suite stays fast; raise them from the command line:
 * {@code -Dcassandra.test.arena_property_schemas=N -Dcassandra.test.arena_property_rows=M}.
 *
 * <p>The whole corpus is run at three inlined-prefix widths: 1, 4, and 8 bytes
 * ({@code cassandra.cql.arena_aggregation.sort_prefix_bytes}).  At width 8 the packer's left-align shift
 * is a no-op; the narrow widths 1 and 4 exercise the shift, so a wrong narrow-width pack that silently
 * mis-orders is caught here.  The comparator re-reads the knob when it is constructed (once per sort), so
 * setting the property before the run applies the width.
 */
@RunWith(Parameterized.class)
public class ArenaResidentSortPropertyTest
{
    private static final Logger logger = LoggerFactory.getLogger(ArenaResidentSortPropertyTest.class);

    // Inlined-prefix widths to run the whole property corpus at.  8 is the default (shift is a no-op); 1
    // and 4 exercise packPrefix's left-align shift path, which the 8-byte-only runs never touched.
    @Parameterized.Parameters(name = "sort_prefix_bytes={0}")
    public static Collection<Object[]> prefixWidths()
    {
        return Arrays.asList(new Object[][]{ { 1 }, { 4 }, { 8 } });
    }

    @Parameterized.Parameter
    public int prefixBytes;

    private static final int SCHEMAS = CassandraRelevantProperties.TEST_ARENA_PROPERTY_SCHEMAS.getInt();
    private static final int ROWS = CassandraRelevantProperties.TEST_ARENA_PROPERTY_ROWS.getInt();
    private static final long SEED = CassandraRelevantProperties.TEST_ARENA_PROPERTY_SEED.getLong();

    private static final int MAX_COLUMNS = 5;
    private static final int VALUE_POOL = 8;  // small, so keys tie often and the full-key tie-break runs
    private static final int NULL_PERCENT = 10;
    private static final long BLOCK_SIZE = 256L * 1024L;

    // Supported sort-key types, resolved from Harry's type table at class load, filtered to those the
    // arena actually accepts.  float/double are excluded on purpose: NaN and -0.0 make AbstractType.compare
    // and the byte-comparable encoding disagree at the fringes, which would be an oracle-vs-oracle
    // mismatch, not an arena bug; that fringe is out of scope for this sort-correctness property.
    private static final List<AbstractType<?>> SUPPORTED_TYPES = supportedTypes();

    @BeforeClass
    public static void sizeArena()
    {
        // Size a single generous window big enough for the whole corpus, before the pool is first used.
        long perRowWorstCase = (long) MAX_COLUMNS * (4 + 64) + ArenaRowBuffer.INDEX_ENTRY_BYTES;
        long raw = Math.max(8L * 1024 * 1024, perRowWorstCase * ROWS * 2);
        long window = ((raw + BLOCK_SIZE - 1) / BLOCK_SIZE) * BLOCK_SIZE;

        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_ENABLED.setBoolean(true);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(window);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(window);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_CONCURRENT_WINDOWS.setInt(2);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(window);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_ROWS.setInt(ROWS + 16);
        logger.info("Arena property test: {} schemas, {} rows, window {} bytes, {} supported types",
                    SCHEMAS, ROWS, window, SUPPORTED_TYPES.size());
    }

    private static List<AbstractType<?>> supportedTypes()
    {
        List<AbstractType<?>> out = new ArrayList<>();
        for (ColumnSpec.DataType<?> dt : ColumnSpec.TYPES)
        {
            AbstractType<?> t = dt.asServerType();
            String cql = dt.toString();
            if (cql.equals("float") || cql.equals("double"))
                continue;
            if (ArenaEncoding.isEncodable(t) && ArenaEncoding.supportsByteComparableSortKey(t))
                out.add(t);
        }
        if (out.isEmpty())
            throw new IllegalStateException("no supported arena sort-key types resolved from Harry");
        return out;
    }

    @Test
    public void generatedSchemasSortLikeTheTypeComparator()
    {
        // Apply this run's prefix width and confirm the knob the comparator reads holds the value; a
        // fresh comparator (built once per sort) picks it up.
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_SORT_PREFIX_BYTES.setInt(prefixBytes);
        assertThat(CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_SORT_PREFIX_BYTES.getInt())
            .as("effective sort_prefix_bytes for this run")
            .isEqualTo(prefixBytes);
        logger.info("Arena property test running at sort_prefix_bytes={}", prefixBytes);

        for (int schema = 0; schema < SCHEMAS; schema++)
        {
            EntropySource rng = new PcgRSUFast(SEED + schema, 0x51D57EA1L);
            runOneSchema(schema, rng);
        }
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private void runOneSchema(int schema, EntropySource rng)
    {
        int columnCount = 1 + bounded(rng, MAX_COLUMNS);

        // Pick a type, reversal, and value generator per column.
        AbstractType<?>[] types = new AbstractType<?>[columnCount];
        boolean[] reversed = new boolean[columnCount];
        List<List<byte[]>> valuePools = new ArrayList<>(columnCount);
        for (int c = 0; c < columnCount; c++)
        {
            AbstractType<?> type = SUPPORTED_TYPES.get(bounded(rng, SUPPORTED_TYPES.size()));
            types[c] = type;
            reversed[c] = rng.nextBoolean();

            Generator<Object> gen = TypeAdapters.forValues((AbstractType) type);
            List<byte[]> pool = new ArrayList<>(VALUE_POOL);
            for (int v = 0; v < VALUE_POOL; v++)
            {
                Object value = gen.generate(rng);
                ByteBuffer bb = ((AbstractType) type).decomposeUntyped(value);
                pool.add(toBytes(bb));
            }
            valuePools.add(pool);
        }

        // The sort key is a non-empty subset of the columns (at least column 0).
        int keyCount = 1 + bounded(rng, columnCount);
        List<Integer> keyIndices = new ArrayList<>(keyCount);
        for (int i = 0; i < keyCount; i++)
            keyIndices.add(i);
        List<AbstractType<?>> keyTypes = new ArrayList<>(keyCount);
        List<Boolean> keyReversed = new ArrayList<>(keyCount);
        for (int i : keyIndices)
        {
            keyTypes.add(types[i]);
            keyReversed.add(reversed[i]);
        }

        // Build the rows: each column draws from its small pool, ~NULL_PERCENT null.
        List<List<byte[]>> rows = new ArrayList<>(ROWS);
        for (int r = 0; r < ROWS; r++)
        {
            List<byte[]> row = new ArrayList<>(columnCount);
            for (int c = 0; c < columnCount; c++)
            {
                if (bounded(rng, 100) < NULL_PERCENT)
                    row.add(null);
                else
                    row.add(valuePools.get(c).get(bounded(rng, VALUE_POOL)));
            }
            rows.add(row);
        }

        Oracle oracle = new Oracle(keyIndices, keyTypes, keyReversed);
        ArenaOperatorPlan plan = ArenaOperatorPlan.forSort(keyIndices, keyTypes, keyReversed);

        // ---- Full sort (introsort branch) ----
        List<List<byte[]>> fullSorted = ArenaAggregationOperator.sortSyntheticRows(rows, columnCount, plan, 0);
        assertThat(fullSorted)
            .as("schema %d full sort must return every row", schema)
            .hasSize(ROWS);
        assertOrdered(schema, "full", fullSorted, oracle);
        assertThat(rowMultiset(fullSorted))
            .as("schema %d full sort must be a permutation of the input", schema)
            .isEqualTo(rowMultiset(rows));

        // ---- Top-K (bounded-heap branch): only when a strict top-K applies ----
        if (ROWS > 4)
        {
            int limit = 1 + bounded(rng, ROWS - 1); // 0 < limit < ROWS
            List<List<byte[]>> topK = ArenaAggregationOperator.sortSyntheticRows(rows, columnCount, plan, limit);
            assertThat(topK)
                .as("schema %d top-%d must return exactly limit rows", schema, limit)
                .hasSize(limit);
            assertOrdered(schema, "top-" + limit, topK, oracle);

            // The KEY multiset of the arena top-K equals that of the oracle's k smallest.  Which specific
            // row is chosen among key-ties is unspecified (unstable heap), but the KEYS are determined.
            List<List<byte[]>> oracleSorted = new ArrayList<>(rows);
            oracleSorted.sort(oracle);
            assertThat(keyMultiset(topK, keyIndices))
                .as("schema %d top-%d key multiset must equal the oracle's k smallest keys", schema, limit)
                .isEqualTo(keyMultiset(oracleSorted.subList(0, limit), keyIndices));
        }
    }

    private void assertOrdered(int schema, String label, List<List<byte[]>> out, Oracle oracle)
    {
        for (int i = 1; i < out.size(); i++)
            assertThat(oracle.compare(out.get(i - 1), out.get(i)))
                .as("schema %d %s output out of order at pair %d..%d", schema, label, i - 1, i)
                .isLessThanOrEqualTo(0);
    }

    /**
     * The oracle: compares two rows by the key columns with the comparator's rules -- null-first per
     * column (never flipped by direction), else {@link AbstractType#compare} with reversal applied by
     * argument swap.  This mirrors {@link ArenaResidentSortBurnTest}'s reference comparator, generalized
     * to an arbitrary key.
     */
    private static final class Oracle implements java.util.Comparator<List<byte[]>>
    {
        private final List<Integer> keyIndices;
        private final List<AbstractType<?>> keyTypes;
        private final List<Boolean> keyReversed;

        Oracle(List<Integer> keyIndices, List<AbstractType<?>> keyTypes, List<Boolean> keyReversed)
        {
            this.keyIndices = keyIndices;
            this.keyTypes = keyTypes;
            this.keyReversed = keyReversed;
        }

        @Override
        public int compare(List<byte[]> a, List<byte[]> b)
        {
            for (int k = 0; k < keyIndices.size(); k++)
            {
                int col = keyIndices.get(k);
                byte[] va = a.get(col);
                byte[] vb = b.get(col);
                if (va == null && vb == null)
                    continue;
                if (va == null)
                    return -1;
                if (vb == null)
                    return 1;
                AbstractType<?> t = keyTypes.get(k);
                ByteBuffer ba = ByteBuffer.wrap(va);
                ByteBuffer bb = ByteBuffer.wrap(vb);
                int cmp = keyReversed.get(k) ? t.compare(bb, ba) : t.compare(ba, bb);
                if (cmp != 0)
                    return cmp;
            }
            return 0;
        }
    }

    // --------------------------------------------------------------------------------------------
    // Canonical encodings for multiset comparison.
    // --------------------------------------------------------------------------------------------

    private static List<String> rowMultiset(List<List<byte[]>> rows)
    {
        List<String> out = new ArrayList<>(rows.size());
        for (List<byte[]> row : rows)
            out.add(canonical(row, null));
        Collections.sort(out);
        return out;
    }

    private static List<String> keyMultiset(List<List<byte[]>> rows, List<Integer> keyIndices)
    {
        List<String> out = new ArrayList<>(rows.size());
        for (List<byte[]> row : rows)
            out.add(canonical(row, keyIndices));
        Collections.sort(out);
        return out;
    }

    /** Join the columns (or only the key columns) as null-safe hex, so equal rows/keys map to equal strings. */
    private static String canonical(List<byte[]> row, List<Integer> onlyColumns)
    {
        StringBuilder sb = new StringBuilder();
        if (onlyColumns == null)
        {
            for (byte[] col : row)
                append(sb, col);
        }
        else
        {
            for (int c : onlyColumns)
                append(sb, row.get(c));
        }
        return sb.toString();
    }

    private static void append(StringBuilder sb, byte[] col)
    {
        sb.append(col == null ? "N" : Hex.bytesToHex(col)).append('|');
    }

    /**
     * A uniform index in {@code [0, n)}.  Harry's {@link EntropySource#nextLong(long, long)} on
     * {@link PcgRSUFast} is min/max INCLUSIVE (it routes through {@code RngUtils.trim}), so the exclusive
     * upper bound has to be passed as {@code n - 1}.
     */
    private static int bounded(EntropySource rng, int n)
    {
        return (int) rng.nextLong(0, n - 1);
    }

    private static byte[] toBytes(ByteBuffer bb)
    {
        byte[] out = new byte[bb.remaining()];
        bb.duplicate().get(out);
        return out;
    }
}
