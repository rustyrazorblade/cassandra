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
package org.apache.cassandra.flight;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.security.Key;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.DenseUnionVector;

/** A Flight SQL client for the server tests, with the contract headers on every call. */
public final class FlightTestClient implements AutoCloseable
{
    public final BufferAllocator allocator;
    public final FlightClient client;
    public final FlightSqlClient sql;

    private FlightTestClient(BufferAllocator allocator, FlightClient client)
    {
        this.allocator = allocator;
        this.client = client;
        this.sql = new FlightSqlClient(client);
    }

    public static FlightTestClient plain(int port)
    {
        BufferAllocator allocator = new RootAllocator();
        return new FlightTestClient(allocator, FlightClient.builder(allocator, Location.forGrpcInsecure("127.0.0.1", port)).build());
    }

    /** A TLS client that trusts the PEM truststore and, when given, presents a client certificate. */
    public static FlightTestClient tls(int port, String trustPem, InputStream clientCert, InputStream clientKey) throws IOException
    {
        BufferAllocator allocator = new RootAllocator();
        FlightClient.Builder builder = FlightClient.builder(allocator, Location.forGrpcTls("127.0.0.1", port));
        try (InputStream trust = new FileInputStream(trustPem))
        {
            builder.trustedCertificates(trust);
            if (clientCert != null)
                builder.clientCertificate(clientCert, clientKey);
            return new FlightTestClient(allocator, builder.build());
        }
    }

    /** Reads a JKS keystore into a PEM certificate chain and a PKCS#8 PEM key, for the Flight client. */
    public static InputStream[] pemFromKeystore(String path, String password) throws Exception
    {
        KeyStore keystore = KeyStore.getInstance("JKS");
        try (InputStream in = new FileInputStream(path))
        {
            keystore.load(in, password.toCharArray());
        }
        String alias = keystore.aliases().nextElement();
        Key key = keystore.getKey(alias, password.toCharArray());
        StringBuilder certs = new StringBuilder();
        for (Certificate c : keystore.getCertificateChain(alias))
            certs.append(pem("CERTIFICATE", c.getEncoded()));
        return new InputStream[]{ new ByteArrayInputStream(certs.toString().getBytes(StandardCharsets.US_ASCII)),
                                  new ByteArrayInputStream(pem("PRIVATE KEY", key.getEncoded()).getBytes(StandardCharsets.US_ASCII)) };
    }

    private static String pem(String type, byte[] der)
    {
        return "-----BEGIN " + type + "-----\n" + Base64.getMimeEncoder(64, new byte[]{ '\n' }).encodeToString(der) + "\n-----END " + type + "-----\n";
    }

    public static int freePort() throws IOException
    {
        try (ServerSocket socket = new ServerSocket(0))
        {
            return socket.getLocalPort();
        }
    }

    public static CallOption headers(String user, String password, String... extra)
    {
        FlightCallHeaders headers = new FlightCallHeaders();
        if (user != null)
            headers.insert("authorization", "Basic " + Base64.getEncoder().encodeToString((user + ':' + password).getBytes(StandardCharsets.UTF_8)));
        headers.insert(FlightSqlContract.CONTRACT_VERSION_HEADER, FlightSqlContract.CONTRACT_VERSION);
        for (int i = 0; i < extra.length; i += 2)
            headers.insert(extra[i], extra[i + 1]);
        return new HeaderCallOption(headers);
    }

    /** The values of one Utf8 column of every batch of the info's endpoint. */
    public List<String> column(FlightInfo info, String name, CallOption option) throws Exception
    {
        List<String> values = new ArrayList<>();
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), option))
        {
            while (stream.next())
            {
                VarCharVector v = (VarCharVector) stream.getRoot().getVector(name);
                for (int r = 0; r < stream.getRoot().getRowCount(); r++)
                    values.add(v.isNull(r) ? null : v.getObject(r).toString());
            }
        }
        return values;
    }

    public int rows(FlightInfo info, CallOption option) throws Exception
    {
        int rows = 0;
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), option))
        {
            while (stream.next())
                rows += stream.getRoot().getRowCount();
        }
        return rows;
    }

    public Map<Integer, String> sqlInfo(CallOption option) throws Exception
    {
        Map<Integer, String> entries = new HashMap<>();
        FlightInfo info = sql.getSqlInfo(new int[0], option);
        try (FlightStream stream = sql.getStream(info.getEndpoints().get(0).getTicket(), option))
        {
            while (stream.next())
            {
                VectorSchemaRoot root = stream.getRoot();
                UInt4Vector names = (UInt4Vector) root.getVector("info_name");
                DenseUnionVector values = (DenseUnionVector) root.getVector("value");
                for (int r = 0; r < root.getRowCount(); r++)
                    entries.put((int) names.getValueAsLong(r), String.valueOf(values.getObject(r)));
            }
        }
        return entries;
    }

    @Override
    public void close() throws Exception
    {
        sql.close();
        allocator.close();
    }
}
