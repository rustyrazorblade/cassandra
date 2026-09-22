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

package org.apache.cassandra.db.cursorreads;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;

import static org.apache.cassandra.harry.checker.TestHelper.withRandom;
import static org.junit.Assert.assertTrue;

/**
 * Burn tier of {@link Cursor2iHarryReadDifferentialTest}: the same Harry-driven cursor-vs-iterator 2i
 * differential, reusing the parent's whole build-and-compare core, scaled up via system properties and
 * asserting the sweep exercised at least 100K written rows in total.
 *
 * <p>All knobs are overridable so a deep overnight run is a matter of properties, not a recompile:
 * <ul>
 *   <li>{@code cassandra.cursor_2i_burn_seed} — top seed (default fixed for reproducibility)</li>
 *   <li>{@code cassandra.cursor_2i_burn_examples} — number of random schemas swept</li>
 *   <li>{@code cassandra.cursor_2i_burn_partitions} — partitions per schema</li>
 *   <li>{@code cassandra.cursor_2i_burn_rows} — clustering rows per partition</li>
 *   <li>{@code cassandra.cursor_2i_burn_ops} — write/delete ops per flush round</li>
 *   <li>{@code cassandra.cursor_2i_burn_flush_rounds} — flushed sstables per schema</li>
 * </ul>
 *
 * <p>Row accounting is a lower bound: each schema issues {@code ops * flushRounds + overlay} write/delete
 * ops, of which roughly 70% are row inserts (see the parent's op mix). The burn defaults are sized so the
 * conservative insert count across all examples clears 100K, and the test asserts the realized total does.
 *
 * <h2>How to run</h2>
 * Like the parent, the frozen clock must ride {@code test.jvm.args}; a bare {@code -Dcassandra.clock} is
 * not forwarded into the test fork. The parent's {@code freezeClock()} guard fails loud without it. Run:
 * <pre>
 * ../../test-isolated.sh test-latest -Dtest.name=Cursor2iHarryReadBurnTest \
 *     -Dtest.jvm.args="-Dcassandra.clock=org.apache.cassandra.db.cursorreads.FreezableClock"
 * </pre>
 */
public class Cursor2iHarryReadBurnTest extends Cursor2iHarryReadDifferentialTest
{
    private static final Logger logger = LoggerFactory.getLogger(Cursor2iHarryReadBurnTest.class);

    private static final long BURN_SEED = CassandraRelevantProperties.TEST_DIFFERENTIAL_CURSOR_2I_BURN_SEED.getLong();
    private static final int BURN_EXAMPLES = CassandraRelevantProperties.TEST_DIFFERENTIAL_CURSOR_2I_BURN_EXAMPLES.getInt();
    private static final int BURN_PARTITIONS = CassandraRelevantProperties.TEST_DIFFERENTIAL_CURSOR_2I_BURN_PARTITIONS.getInt();
    private static final int BURN_ROWS = CassandraRelevantProperties.TEST_DIFFERENTIAL_CURSOR_2I_BURN_ROWS.getInt();
    private static final int BURN_OPS = CassandraRelevantProperties.TEST_DIFFERENTIAL_CURSOR_2I_BURN_OPS.getInt();
    private static final int BURN_FLUSH_ROUNDS = CassandraRelevantProperties.TEST_DIFFERENTIAL_CURSOR_2I_BURN_FLUSH_ROUNDS.getInt();

    /** Fraction of ops that are row inserts in the parent's op mix (choice < 70 of 100). */
    private static final double INSERT_FRACTION = 0.70;
    private static final long MIN_ROWS = 100_000;

    @Test
    public void burnIndexedReadsMatchAcrossPaths() throws Throwable
    {
        logger.info("Cursor2iHarryReadBurnTest seed={}L examples={} partitions={} rows={} ops={} flushRounds={}",
                    BURN_SEED, BURN_EXAMPLES, BURN_PARTITIONS, BURN_ROWS, BURN_OPS, BURN_FLUSH_ROUNDS);

        int overlayOps = Math.max(8, BURN_OPS / 4);
        Params burn = new Params(256, BURN_PARTITIONS, BURN_ROWS, BURN_OPS, BURN_FLUSH_ROUNDS,
                                 overlayOps, 10, false);

        long writeOpsPerExample = (long) BURN_OPS * BURN_FLUSH_ROUNDS + overlayOps;
        long approxRows = Math.round(writeOpsPerExample * BURN_EXAMPLES * INSERT_FRACTION);
        assertTrue("burn tier must be SIZED for at least " + MIN_ROWS + " rows of writes; configured for ~" +
                   approxRows + " (raise cassandra.cursor_2i_burn_* knobs)", approxRows >= MIN_ROWS);

        ROWS_INSERTED.set(0);
        withRandom(BURN_SEED, rng -> {
            for (int i = 0; i < BURN_EXAMPLES; i++)
                runExample(rng.next(), burn, "burn example " + i);
        });

        long realized = ROWS_INSERTED.get();
        logger.info("Cursor2iHarryReadBurnTest realized row-insert ops = {}", realized);
        assertTrue("burn tier must REALIZE at least " + MIN_ROWS + " row-insert ops; realized " + realized,
                   realized >= MIN_ROWS);
    }
}
