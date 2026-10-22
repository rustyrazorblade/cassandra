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

import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.TrustManagerFactory;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.io.compress.BufferType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Encrypts and decrypts in place on pooled buffers with the JDK (SunJCE / SunJSSE) providers.
 * The JDK AES/GCM cipher walks the attachments of direct buffers and expects each one to be a
 * direct buffer, so the pool must not attach any other kind of object.
 */
public class BufferPoolEncryptionTest
{
    private static final String KEYSTORE = "test/conf/cassandra_ssl_test.keystore";
    private static final String TRUSTSTORE = "test/conf/cassandra_ssl_test.truststore";
    private static final char[] PASSWORD = "cassandra".toCharArray();

    private BufferPool pool;

    @Before
    public void setUp()
    {
        pool = new BufferPool("encryption_test_pool", 16 << 20, false);
    }

    @After
    public void tearDown()
    {
        pool.unsafeReset();
    }

    @Test
    public void testAesGcmInPlaceOnPooledBuffers() throws Exception
    {
        // tiny pool, normal pool and a buffer that fills a whole chunk
        for (int size : new int[]{ 100, 1000, 8 << 10, 64 << 10, BufferPool.NORMAL_CHUNK_SIZE })
            aesGcmRoundTrip(size);
    }

    @Test
    public void testAesGcmBetweenTwoPooledBuffersInOneChunk() throws Exception
    {
        SecretKeySpec key = new SecretKeySpec(new byte[16], "AES");
        byte[] plain = randomBytes(4096, 1);

        // two buffers sliced from the same chunk share the same root memory
        ByteBuffer first = pool.get(8192, BufferType.OFF_HEAP);
        ByteBuffer second = pool.get(8192, BufferType.OFF_HEAP);
        try
        {
            first.put(plain).flip();
            Cipher encrypt = Cipher.getInstance("AES/GCM/NoPadding", "SunJCE");
            encrypt.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(128, new byte[12]));
            encrypt.doFinal(first, second);
            second.flip();

            first.clear();
            Cipher decrypt = Cipher.getInstance("AES/GCM/NoPadding", "SunJCE");
            decrypt.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, new byte[12]));
            decrypt.doFinal(second, first);
            first.flip();
            assertEquals(ByteBuffer.wrap(plain), first);
        }
        finally
        {
            pool.put(first);
            pool.put(second);
        }
    }

    @Test
    public void testJdkSslEngineOverPooledBuffers() throws Exception
    {
        SSLContext context = sslContext();
        SSLEngine client = context.createSSLEngine("localhost", 7000);
        client.setUseClientMode(true);
        SSLEngine server = context.createSSLEngine();
        server.setUseClientMode(false);
        exchange(pool, client, server, 64, 1);
    }

    private void aesGcmRoundTrip(int size) throws Exception
    {
        SecretKeySpec key = new SecretKeySpec(new byte[16], "AES");
        byte[] iv = new byte[12];
        int tagLength = 16;
        byte[] plain = randomBytes(size - tagLength, size);

        ByteBuffer buffer = pool.get(size, BufferType.OFF_HEAP);
        try
        {
            buffer.put(plain).flip();

            Cipher encrypt = Cipher.getInstance("AES/GCM/NoPadding", "SunJCE");
            encrypt.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(tagLength * 8, iv));
            ByteBuffer src = buffer.duplicate();
            buffer.clear();
            encrypt.doFinal(src, buffer);
            buffer.flip();
            assertEquals(size, buffer.remaining());

            Cipher decrypt = Cipher.getInstance("AES/GCM/NoPadding", "SunJCE");
            decrypt.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(tagLength * 8, iv));
            src = buffer.duplicate();
            buffer.clear();
            decrypt.doFinal(src, buffer);
            buffer.flip();
            assertEquals(ByteBuffer.wrap(plain), buffer);
        }
        finally
        {
            pool.put(buffer);
        }
    }

    static byte[] randomBytes(int length, long seed)
    {
        byte[] bytes = new byte[length];
        new Random(seed).nextBytes(bytes);
        return bytes;
    }

    static SSLContext sslContext() throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance("JKS");
        try (InputStream in = new FileInputStream(KEYSTORE))
        {
            keyStore.load(in, PASSWORD);
        }
        KeyStore trustStore = KeyStore.getInstance("JKS");
        try (InputStream in = new FileInputStream(TRUSTSTORE))
        {
            trustStore.load(in, PASSWORD);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, PASSWORD);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);
        SSLContext context = SSLContext.getInstance("TLSv1.3", "SunJSSE");
        context.init(kmf.getKeyManagers(), tmf.getTrustManagers(), new SecureRandom());
        return context;
    }

    /**
     * Runs a TLS handshake between two JDK engines and then sends {@code messages} records each way.
     * Every network and application buffer comes from {@code pool} and goes back to it.
     */
    static void exchange(BufferPool pool, SSLEngine client, SSLEngine server, int messages, long seed) throws Exception
    {
        int packetSize = client.getSession().getPacketBufferSize();
        int appSize = client.getSession().getApplicationBufferSize();
        List<ByteBuffer> buffers = new ArrayList<>();
        try
        {
            ByteBuffer clientOut = take(pool, buffers, appSize);
            ByteBuffer clientIn = take(pool, buffers, appSize);
            ByteBuffer serverOut = take(pool, buffers, appSize);
            ByteBuffer serverIn = take(pool, buffers, appSize);
            ByteBuffer clientToServer = take(pool, buffers, packetSize);
            ByteBuffer serverToClient = take(pool, buffers, packetSize);

            clientOut.flip();
            serverOut.flip();
            client.beginHandshake();
            server.beginHandshake();
            int rounds = 0;
            // keep going until both sides finish and every handshake record has been read
            while (!handshakeDone(client) || !handshakeDone(server) || clientToServer.position() > 0 || serverToClient.position() > 0)
            {
                assertTrue("handshake did not finish", ++rounds < 1000);
                step(client, clientOut, clientToServer, serverToClient, clientIn);
                step(server, serverOut, serverToClient, clientToServer, serverIn);
            }

            Random random = new Random(seed);
            for (int i = 0; i < messages; i++)
            {
                byte[] payload = new byte[1 + random.nextInt(appSize / 2)];
                random.nextBytes(payload);
                send(client, payload, clientOut, clientToServer, server, serverIn);
                send(server, payload, serverOut, serverToClient, client, clientIn);
            }
        }
        finally
        {
            for (ByteBuffer buffer : buffers)
                pool.put(buffer);
        }
    }

    private static ByteBuffer take(BufferPool pool, List<ByteBuffer> buffers, int size)
    {
        ByteBuffer buffer = pool.get(size, BufferType.OFF_HEAP);
        buffers.add(buffer);
        return buffer;
    }

    private static boolean handshakeDone(SSLEngine engine)
    {
        HandshakeStatus status = engine.getHandshakeStatus();
        return status == HandshakeStatus.NOT_HANDSHAKING || status == HandshakeStatus.FINISHED;
    }

    private static void step(SSLEngine engine, ByteBuffer appOut, ByteBuffer netOut, ByteBuffer netIn, ByteBuffer appIn) throws Exception
    {
        HandshakeStatus status = engine.getHandshakeStatus();
        while (status == HandshakeStatus.NEED_TASK)
        {
            Runnable task;
            while ((task = engine.getDelegatedTask()) != null)
                task.run();
            status = engine.getHandshakeStatus();
        }
        if (status == HandshakeStatus.NEED_WRAP)
        {
            engine.wrap(appOut, netOut);
        }
        else if (netIn.position() > 0)
        {
            netIn.flip();
            engine.unwrap(netIn, appIn);
            netIn.compact();
        }
    }

    private static void send(SSLEngine from, byte[] payload, ByteBuffer appOut, ByteBuffer net, SSLEngine to, ByteBuffer appIn) throws Exception
    {
        appOut.clear();
        appOut.put(payload).flip();
        net.clear();
        while (appOut.hasRemaining())
            assertEquals(SSLEngineResult.Status.OK, from.wrap(appOut, net).getStatus());
        net.flip();
        appIn.clear();
        while (net.hasRemaining())
            assertEquals(SSLEngineResult.Status.OK, to.unwrap(net, appIn).getStatus());
        appIn.flip();
        assertEquals(ByteBuffer.wrap(payload), appIn);
    }
}
