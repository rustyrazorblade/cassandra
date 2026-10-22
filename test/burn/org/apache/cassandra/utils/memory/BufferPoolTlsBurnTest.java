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

package org.apache.cassandra.utils.memory;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Sends many TLS records between JDK SSLEngines, and runs AES/GCM in place, on buffers taken from a pool
 * and put back after each record. Checks that every buffer comes back, that the pool does not grow once
 * it is warm, and, with ref tracing on, that no Ref leaks are reported.
 *
 * Set {@code -Dcassandra.test.buffer_pool_tls_burn.records} (default 100000) and
 * {@code -Dcassandra.test.buffer_pool_tls_burn.threads} (default 4) to change the size of the run.
 */
public class BufferPoolTlsBurnTest
{
    private static final Logger logger = LoggerFactory.getLogger(BufferPoolTlsBurnTest.class);

    private static final int RECORDS = Integer.getInteger("cassandra.test.buffer_pool_tls_burn.records", 100_000); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    private static final int THREADS = Integer.getInteger("cassandra.test.buffer_pool_tls_burn.threads", 4); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    // start a new TLS session after this many records, so handshakes are part of the run
    private static final int RECORDS_PER_SESSION = 5_000;

    private final AtomicInteger leaks = new AtomicInteger();
    private BufferPool pool;

    @Before
    public void setUp()
    {
        Ref.setOnLeak(state -> leaks.incrementAndGet());
        pool = new BufferPool("tls_burn_pool", 64 << 20, true);
    }

    @After
    public void tearDown()
    {
        Ref.setOnLeak(null);
    }

    @Test
    public void testTlsRecordsOverPooledBuffers() throws Exception
    {
        SSLContext context = BufferPoolEncryptionTest.sslContext();
        AtomicLong done = new AtomicLong();
        long[] poolSizeAtHalf = { -1 };
        long[] tracedAtHalf = { -1 };
        long directBefore = directMemoryUsed();

        ExecutorService executor = Executors.newFixedThreadPool(THREADS);
        List<Future<?>> futures = new ArrayList<>();
        int perThread = RECORDS / THREADS;
        long start = System.nanoTime();
        for (int t = 0; t < THREADS; t++)
        {
            futures.add(executor.submit(() -> {
                run(context, perThread, () -> {
                    if (done.incrementAndGet() == RECORDS / 2)
                    {
                        poolSizeAtHalf[0] = pool.sizeInBytes();
                        tracedAtHalf[0] = BufferPool.tracedBufferCount();
                    }
                });
                return null;
            }));
        }
        for (Future<?> future : futures)
            future.get();
        executor.shutdown();
        assertTrue(executor.awaitTermination(1, TimeUnit.MINUTES));
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        // give the reference reaper a chance to report anything that was dropped
        for (int i = 0; i < 5; i++)
        {
            System.gc();
            // a put and get on the pool lets the traced map drop entries whose keys were collected
            pool.put(pool.get(64, BufferType.OFF_HEAP));
            Uninterruptibles.sleepUninterruptibly(200, TimeUnit.MILLISECONDS);
        }

        long poolSize = pool.sizeInBytes();
        int traced = BufferPool.tracedBufferCount();
        long macroChunks = poolSize / BufferPool.GlobalPool.MACRO_CHUNK_SIZE;
        logger.info("records={} threads={} elapsed={}ms tracing={} poolSize at half={} at end={} used={} overflow={} " +
                    "traced refs at half={} at end={} (normal chunk slabs={}) direct memory before={} after={} leaks={}",
                    done.get(), THREADS, elapsedMillis, Ref.TRACE_ENABLED, poolSizeAtHalf[0], poolSize, pool.usedSizeInBytes(),
                    pool.overflowMemoryInBytes(), tracedAtHalf[0], traced, macroChunks * 64, directBefore, directMemoryUsed(), leaks.get());

        assertEquals((long) perThread * THREADS, done.get());
        assertEquals("every buffer must go back to the pool", 0, pool.usedSizeInBytes());
        assertEquals("no buffer may come from outside the pool", 0, pool.overflowMemoryInBytes());
        assertEquals("the pool must not grow after the first half of the run", poolSizeAtHalf[0], poolSize);
        assertEquals("no Ref leaks may be reported", 0, leaks.get());
        if (Ref.TRACE_ENABLED)
        {
            // what is left is one Ref per normal chunk slab, and the tiny chunks still held by the thread pools
            assertTrue("traced refs " + traced + " for " + macroChunks + " macro chunks",
                       traced - macroChunks * 64 <= 3L * THREADS);
        }
    }

    private void run(SSLContext context, int records, Runnable onRecord) throws Exception
    {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        SecretKeySpec key = new SecretKeySpec(new byte[16], "AES");
        int sent = 0;
        while (sent < records)
        {
            SSLEngine client = context.createSSLEngine("localhost", 7000);
            client.setUseClientMode(true);
            SSLEngine server = context.createSSLEngine();
            server.setUseClientMode(false);
            BufferPoolEncryptionTest.exchange(pool, client, server, 0, random.nextLong());

            int packetSize = client.getSession().getPacketBufferSize();
            int appSize = client.getSession().getApplicationBufferSize();
            for (int i = 0; i < RECORDS_PER_SESSION && sent < records; i++, sent++)
            {
                // mix of sizes from the tiny pool and the normal pool; each fits in one TLS record
                int length = random.nextInt(4) == 0 ? 1 + random.nextInt(8 << 10) : 1 + random.nextInt(1024);
                boolean toServer = random.nextBoolean();
                sendRecord(toServer ? client : server, toServer ? server : client, length, packetSize, appSize, random);
                cipherInPlace(key, 17 + random.nextInt(8192), random);
                onRecord.run();
            }
        }
    }

    private void sendRecord(SSLEngine from, SSLEngine to, int length, int packetSize, int appSize, ThreadLocalRandom random) throws Exception
    {
        ByteBuffer appOut = pool.get(length, BufferType.OFF_HEAP);
        ByteBuffer net = pool.get(packetSize, BufferType.OFF_HEAP);
        ByteBuffer appIn = pool.get(appSize, BufferType.OFF_HEAP);
        try
        {
            byte[] payload = new byte[length];
            random.nextBytes(payload);
            appOut.put(payload).flip();
            while (appOut.hasRemaining())
                assertEquals(SSLEngineResult.Status.OK, from.wrap(appOut, net).getStatus());
            net.flip();
            while (net.hasRemaining())
                assertEquals(SSLEngineResult.Status.OK, to.unwrap(net, appIn).getStatus());
            appIn.flip();
            assertEquals(ByteBuffer.wrap(payload), appIn);
        }
        finally
        {
            pool.put(appIn);
            pool.put(net);
            pool.put(appOut);
        }
    }

    private void cipherInPlace(SecretKeySpec key, int size, ThreadLocalRandom random) throws Exception
    {
        ByteBuffer buffer = pool.get(size, BufferType.OFF_HEAP);
        try
        {
            byte[] plain = new byte[size - 16];
            random.nextBytes(plain);
            byte[] iv = new byte[12];
            random.nextBytes(iv);
            buffer.put(plain).flip();
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding", "SunJCE");
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(128, iv));
            ByteBuffer src = buffer.duplicate();
            buffer.clear();
            cipher.doFinal(src, buffer);
            buffer.flip();
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, iv));
            src = buffer.duplicate();
            buffer.clear();
            cipher.doFinal(src, buffer);
            buffer.flip();
            assertEquals(ByteBuffer.wrap(plain), buffer);
        }
        finally
        {
            pool.put(buffer);
        }
    }

    private static long directMemoryUsed()
    {
        for (BufferPoolMXBean bean : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class))
            if (bean.getName().equals("direct"))
                return bean.getMemoryUsed();
        return -1;
    }
}
