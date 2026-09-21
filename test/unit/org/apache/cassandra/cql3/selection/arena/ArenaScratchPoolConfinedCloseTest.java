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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.MonotonicClock;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/**
 * Pins the single-thread-confined close contract.  A scratch space is acquired, filled, and closed by the
 * SAME thread (the whole query lifecycle runs synchronously on one query-serving thread), so close zeroes
 * the touched extents through the space's confined window on that owning thread and then closes the
 * confined scope.  This proves:
 * <ul>
 *   <li>close on the owning thread zeroes exactly the touched extents, so a re-acquire of the same physical
 *       window never observes a prior tenant's bytes; and</li>
 *   <li>after close the space's window handle is retired, so a stray use faults instead of touching a
 *       window that now belongs to the pool (or a later tenant).</li>
 * </ul>
 *
 * <p>The old design zeroed through the shared reservation and left the confined scope open specifically to
 * support closing a space from a DIFFERENT thread than the one that filled it.  That cross-thread close is
 * unreachable in production -- no path ever closes a query's scratch off its serving thread -- so that
 * machinery was removed.  This test replaces the cross-thread-close test with the confined contract that
 * actually holds.
 */
public class ArenaScratchPoolConfinedCloseTest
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
        // window_bytes == max_bytes, so the pool holds a single window and a re-acquire returns the same
        // physical slot; the second tenant reads back exactly what the first tenant wrote (now zeroed).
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
    public void closeOnOwningThreadZeroesAndRetiresTheWindow() throws Exception
    {
        ArenaScratchPool pool = ArenaScratchPool.getInstance();

        // Acquire, fill, and close all on THIS thread, as a query does.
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

        scratch.close();

        // After close the window handle is retired: any further access faults rather than touching a
        // window the pool may hand to a later tenant.
        try
        {
            space.getLong(0);
            fail("read after close must throw");
        }
        catch (IllegalStateException expected)
        {
            // expected: the space is released
        }
        try
        {
            space.slice(0, Long.BYTES);
            fail("slice after close must throw");
        }
        catch (IllegalStateException expected)
        {
            // expected: the space is released
        }

        // Re-acquire the same physical slot and prove close actually zeroed the touched extents.
        try (ArenaScratchPool.QueryScratch next = pool.acquire(WINDOW, deadline()))
        {
            ArenaScratchPool.ScratchSpace reused = next.space();
            for (long off = 0; off + Long.BYTES <= PAYLOAD_BYTES; off += 4096)
                assertEquals("payload byte at " + off + " must be zero after close",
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
