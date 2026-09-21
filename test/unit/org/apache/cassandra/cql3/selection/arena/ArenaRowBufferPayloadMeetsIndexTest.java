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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Proves the physical collision guard fires when the up-growing payload would meet the down-growing sort
 * index ({@link ArenaRowBuffer} line 193).  The per-query cap is set to the whole window, so the physical
 * window-full check trips before the logical per-query cap, and the failure carries the "payload would
 * meet the sort index" message rather than the per-query-cap message.
 */
public class ArenaRowBufferPayloadMeetsIndexTest
{
    private static final long WINDOW = 1024L * 1024; // 1 MiB, one window
    private static final int COLUMN_BYTES = 1020;    // record = 4-byte prefix + 1020 data = 1024 bytes
    private static final int MAX_ROWS = 1_000_000;   // high, so the row-count limit never trips first

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_WINDOW_BYTES.setLong(WINDOW);
        CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.setLong(WINDOW);
    }

    private static long deadline()
    {
        return MonotonicClock.Global.preciseTime.now() + TimeUnit.SECONDS.toNanos(60);
    }

    private static List<byte[]> row(int seed)
    {
        byte[] bytes = new byte[COLUMN_BYTES];
        for (int i = 0; i < COLUMN_BYTES; i++)
            bytes[i] = (byte) ((seed * 31 + i) & 0xFF);
        return new ArrayList<>(Arrays.asList(bytes));
    }

    @Test
    public void payloadMeetingIndexReportsWindowFull() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();
        try (ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline()))
        {
            // Per-query cap equals the whole window, so the physical collision (payload meets index)
            // trips before the logical per-query cap.
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), 1, MAX_ROWS,
                                                       scratch.perQueryCapBytes());
            try
            {
                for (int r = 0; r < MAX_ROWS; r++)
                    buffer.appendRow(row(r), new boolean[1], r);
                fail("expected the payload to meet the sort index and raise ArenaCapacityException");
            }
            catch (ArenaCapacityException e)
            {
                assertTrue("expected the window-full 'payload would meet the sort index' message, got: "
                           + e.getMessage(),
                           e.getMessage().contains("payload would meet the sort index"));
                // The buffer must have held a meaningful number of rows before the collision, proving it
                // filled the window rather than tripping some earlier guard.
                assertTrue("expected many rows before the collision, saw " + buffer.getRowCount(),
                           buffer.getRowCount() > 100);
            }
        }
    }
}
