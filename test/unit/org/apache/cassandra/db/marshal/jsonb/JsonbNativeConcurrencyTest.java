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
package org.apache.cassandra.db.marshal.jsonb;

import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Concurrency and growth burn test for the reusable per-thread native scratch in {@link JsonbNative}.
 *
 * <p>Many threads hammer every native entry point at once with a mix of small and large inputs
 * (some larger than the initial scratch capacity, and keys longer than the initial secondary
 * scratch, to force the arena to grow). Each thread uses its own deterministic inputs and checks
 * the results exactly, so a scratch that leaked between calls or between threads would corrupt a
 * result and fail an assertion.
 */
public class JsonbNativeConcurrencyTest
{
    private static final int THREADS = 16;
    private static final int ITERATIONS = 3000;

    @Test
    public void concurrentMixedWorkloadStaysCorrect() throws Exception
    {
        JsonbNative jsonb = JsonbNative.getInstance();

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(THREADS);
        CopyOnWriteArrayList<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicLong ops = new AtomicLong();

        for (int t = 0; t < THREADS; t++)
        {
            final int threadId = t;
            Thread thread = new Thread(() ->
            {
                try
                {
                    start.await();
                    for (int i = 0; i < ITERATIONS; i++)
                    {
                        runOnce(jsonb, threadId, i);
                        ops.incrementAndGet();
                    }
                }
                catch (Throwable th)
                {
                    failures.add(th);
                }
                finally
                {
                    done.countDown();
                }
            }, "jsonb-burn-" + t);
            thread.start();
        }

        start.countDown();
        assertTrue("burn threads did not finish in time", done.await(120, TimeUnit.SECONDS));

        if (!failures.isEmpty())
        {
            AssertionError e = new AssertionError("Concurrent JSONB native calls failed: " + failures.size()
                                                  + " error(s); first: " + failures.get(0));
            e.initCause(failures.get(0));
            throw e;
        }

        assertEquals((long) THREADS * ITERATIONS, ops.get());
    }

    /** One deterministic pass exercising every native entry point; results are checked exactly. */
    private void runOnce(JsonbNative jsonb, int threadId, int iteration)
    {
        int id = threadId * 100_000 + iteration;

        // Every ~7th iteration uses a large payload and a long key to force scratch growth.
        boolean large = (iteration % 7) == 0;
        int nameLen = large ? 3000 : 8;
        String longKey = large ? repeat('k', 200) : "name";

        String name = repeat('x', nameLen);
        String json = "{\"id\":" + id + ",\"" + longKey + "\":\"" + name + "\",\"tags\":[1,2,3]}";

        // parse -> binary, and prove round-trip stability
        ByteBuffer bin = jsonb.fromText(json);
        assertNotNull(bin);
        String text = jsonb.toText(bin);
        ByteBuffer bin2 = jsonb.fromText(text);
        assertEquals("binary must be stable across re-parse (thread " + threadId + ")", bin, bin2);

        // typeOf
        assertEquals("object", jsonb.typeOf(bin));

        // getByKey on the id field, rendered back to text must equal the id
        ByteBuffer idVal = jsonb.getByKey(bin, "id");
        assertNotNull(idVal);
        assertEquals(String.valueOf(id), jsonb.toText(idVal));

        // getByKey on the long/name key must return the stored string
        ByteBuffer nameVal = jsonb.getByKey(bin, longKey);
        assertNotNull(nameVal);
        assertEquals("\"" + name + "\"", jsonb.toText(nameVal));

        // existsKey true / false
        assertTrue(jsonb.existsKey(bin, "id"));
        assertFalse(jsonb.existsKey(bin, "does_not_exist_" + id));

        // contains: the object contains {"id":id}
        ByteBuffer probe = jsonb.fromText("{\"id\":" + id + "}");
        assertTrue(jsonb.contains(bin, probe));
        // and it does not contain a probe with a wrong id
        ByteBuffer wrongProbe = jsonb.fromText("{\"id\":" + (id + 1) + "}");
        assertFalse(jsonb.contains(bin, wrongProbe));

        // array access on the tags array
        ByteBuffer tags = jsonb.getByKey(bin, "tags");
        assertNotNull(tags);
        assertEquals("array", jsonb.typeOf(tags));
        assertEquals(3L, jsonb.arrayLength(tags));
        assertEquals("2", jsonb.toText(jsonb.getByIndex(tags, 1)));

        // objectKeys returns a JSONB array; validate it round-trips
        ByteBuffer keys = jsonb.objectKeys(bin);
        assertNotNull(keys);
        jsonb.validate(keys);
        assertEquals("array", jsonb.typeOf(keys));

        // validate the primary binary too
        jsonb.validate(bin);
    }

    private static String repeat(char c, int n)
    {
        char[] a = new char[n];
        java.util.Arrays.fill(a, c);
        return new String(a);
    }
}
