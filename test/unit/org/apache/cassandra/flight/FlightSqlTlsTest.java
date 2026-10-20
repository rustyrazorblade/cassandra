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

import java.io.InputStream;
import java.util.Map;

import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.auth.AuthCacheService;
import org.apache.cassandra.auth.AuthTestUtils;
import org.apache.cassandra.auth.SpiffeCertificateValidator;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.transport.TlsTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * TLS from client_encryption_options, and the two logins the contract allows: Basic credentials over TLS
 * and a client certificate (mTLS), both chosen by the configured authenticator, here
 * MutualTlsWithPasswordFallbackAuthenticator.
 */
public class FlightSqlTlsTest extends CQLTester
{
    private static FlightSqlService service;

    @BeforeClass
    public static void startFlight() throws Exception
    {
        requireNativeProtocolClientEncryption();
        requireNetwork(server -> server.withTlsEncryptionPolicy(EncryptionOptions.TlsEncryptionPolicy.ENCRYPTED), cluster -> {});
        requireAuthentication(new AuthTestUtils.LocalMutualTlsWithPasswordFallbackAuthenticator(
            Map.of("validator_class_name", SpiffeCertificateValidator.class.getSimpleName())));
        DatabaseDescriptor.setFlightSqlPort(FlightTestClient.freePort());
        service = FlightSqlService.start(null);
    }

    @AfterClass
    public static void stopFlight()
    {
        service.stop();
    }

    @Before
    public void clearIdentities() throws Exception
    {
        AuthTestUtils.truncateIdentityRolesTable();
        AuthCacheService.instance.invalidateCaches();
    }

    private static FlightTestClient tls(boolean clientCertificate) throws Exception
    {
        InputStream[] pem = clientCertificate ? FlightTestClient.pemFromKeystore(TlsTestUtils.CLIENT_SPIFFE_KEYSTORE_PATH,
                                                                                TlsTestUtils.CLIENT_SPIFFE_KEYSTORE_PASSWORD)
                                              : new InputStream[2];
        return FlightTestClient.tls(service.port(), TlsTestUtils.SERVER_TRUSTSTORE_PEM_PATH, pem[0], pem[1]);
    }

    @Test
    public void passwordLoginOverTls() throws Exception
    {
        try (FlightTestClient client = tls(false))
        {
            assertThat(client.rows(client.sql.getCatalogs(FlightTestClient.headers("cassandra", "cassandra")),
                                   FlightTestClient.headers("cassandra", "cassandra"))).isZero();
            assertThatThrownBy(() -> client.sql.getCatalogs(FlightTestClient.headers(null, null)))
            .isInstanceOf(FlightRuntimeException.class)
            .satisfies(e -> assertThat(FlightErrorReason.of((FlightRuntimeException) e)).isEqualTo(FlightErrorReason.UNAUTHENTICATED));
        }
    }

    @Test
    public void plainTextIsRefused() throws Exception
    {
        try (FlightTestClient client = FlightTestClient.plain(service.port()))
        {
            assertThatThrownBy(() -> client.sql.getCatalogs(FlightTestClient.headers("cassandra", "cassandra")))
            .isInstanceOf(FlightRuntimeException.class)
            .satisfies(e -> assertThat(((FlightRuntimeException) e).status().code()).isIn(FlightStatusCode.UNAVAILABLE, FlightStatusCode.INTERNAL, FlightStatusCode.UNKNOWN));
        }
    }

    @Test
    public void certificateLogin() throws Exception
    {
        AuthTestUtils.addIdentityToRole(TlsTestUtils.CLIENT_SPIFFE_IDENTITY, "cassandra");
        try (FlightTestClient client = tls(true))
        {
            // No credentials: the certificate identifies the user.
            assertThat(client.rows(client.sql.getCatalogs(FlightTestClient.headers(null, null)), FlightTestClient.headers(null, null))).isZero();
        }
    }

    @Test
    public void certificateWithoutARoleIsRejected() throws Exception
    {
        try (FlightTestClient client = tls(true))
        {
            assertThatThrownBy(() -> client.sql.getCatalogs(FlightTestClient.headers(null, null)))
            .isInstanceOf(FlightRuntimeException.class)
            .satisfies(e -> {
                assertThat(FlightErrorReason.of((FlightRuntimeException) e)).isEqualTo(FlightErrorReason.UNAUTHENTICATED);
                assertThat(e.getMessage()).contains("not authorized");
            });
        }
    }
}
