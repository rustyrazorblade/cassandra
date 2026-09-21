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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Proves a scratch space can be closed and released from a DIFFERENT thread than the one that acquired
 * and wrote it (the cancel / timeout path).  The design zeroes through the SHARED reservation, not the
 * per-acquire confined window, precisely so a cross-thread close works: the shared reservation has no
 * owning-thread restriction, so no {@code WrongThreadException} is thrown and the touched extents are
 * still zeroed.
 */
public class ArenaScratchPoolCrossThreadCloseTest
{
    private static final long WINDOW = 4L * 1024 * 1024; // 4 MiB, one window
    private static final int PAYLOAD_BYTES = 256 * 1024;
    private static final int INDEX_ENTRY_BYTES = 12;
    private static final int INDEX_ENTRIES = 8;
    private static final byte NONZERO = (byte) 0x5C;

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

    private static long entryOffset(long capacity, int p)
    {
        return capacity - (long) (p + 1) * INDEX_ENTRY_BYTES;
    }

    @Test
    public void closeFromAnotherThreadZeroesAndDoesNotThrow() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        // Acquire and write on THIS thread.
        ArenaScratchPool.QueryScratch scratch = pool.acquire(WINDOW, deadline());
        ArenaScratchPool.ScratchSpace space = scratch.space();
        long capacity = space.capacity();

        space.slice(0, PAYLOAD_BYTES).fill(NONZERO);
        for (int p = 0; p < INDEX_ENTRIES; p++)
        {
            long entry = entryOffset(capacity, p);
            space.setLong(entry, 0x0102030405060708L);
            space.setInt(entry + Long.BYTES, 0x0A0B0C0D);
        }

        // Close from a DIFFERENT thread, as a cancel or timeout would.  Capture anything it throws.
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread closer = new Thread(() -> {
            try
            {
                scratch.close();
            }
            catch (Throwable t)
            {
                thrown.set(t);
            }
        }, "cross-thread-closer");
        closer.start();
        closer.join(TimeUnit.SECONDS.toMillis(30));

        assertNull("cross-thread close must not throw (e.g. WrongThreadException)", thrown.get());

        // Re-acquire the same slot and prove the cross-thread close actually zeroed the touched extents.
        try (ArenaScratchPool.QueryScratch next = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace reused = next.space();
            for (long off = 0; off + Long.BYTES <= PAYLOAD_BYTES; off += 4096)
                assertEquals("payload byte at " + off + " must be zero after cross-thread close",
                             0L, reused.getLong(off));
            for (int p = 0; p < INDEX_ENTRIES; p++)
            {
                long entry = entryOffset(capacity, p);
                assertEquals("index prefix at position " + p + " must be zero", 0L, reused.getLong(entry));
                assertEquals("index pointer at position " + p + " must be zero", 0,
                             reused.getInt(entry + Long.BYTES));
            }
        }
    }
}
