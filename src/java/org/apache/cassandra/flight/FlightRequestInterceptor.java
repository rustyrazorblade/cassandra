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

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.cert.Certificate;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

/**
 * Checks every Flight call before it runs: the contract version header, then the login.  The login is
 * done once per call, with Basic credentials, the client certificate, or a bearer token that this node
 * issued in the Flight handshake.  The result is a {@link FlightRequest} in the call's gRPC context.
 */
public final class FlightRequestInterceptor implements ServerInterceptor
{
    /** How a node checks a caller. */
    public interface Login
    {
        /**
         * Checks the credentials and returns who the caller is.  The user and password are null when the
         * call sent no Basic credentials; the certificates are null without TLS client authentication.
         */
        Object authenticate(InetSocketAddress remote, Certificate[] certificates, String user, String password);

        /** Starts the per-call login of an authenticated caller, including the client address check. */
        Object open(Object identity, InetSocketAddress remote);
    }

    private static final String AUTHORIZATION = "authorization";
    private static final Metadata.Key<String> AUTHORIZATION_KEY = Metadata.Key.of(AUTHORIZATION, Metadata.ASCII_STRING_MARSHALLER);
    private static final Metadata.Key<String> REASON_KEY = Metadata.Key.of(FlightSqlContract.ERROR_REASON_TRAILER,
                                                                           Metadata.ASCII_STRING_MARSHALLER);
    private static final String HANDSHAKE = "Handshake";

    private final Login login;
    // Bearer tokens are valid only on this node, as the contract says.
    private final Cache<String, Object> bearerTokens = Caffeine.newBuilder()
                                                               .expireAfterAccess(1, TimeUnit.HOURS)
                                                               .maximumSize(100_000)
                                                               .build();

    public FlightRequestInterceptor(Login login)
    {
        this.login = login;
    }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next)
    {
        Map<String, String> values = new HashMap<>();
        for (String key : headers.keys())
            if (!key.endsWith(Metadata.BINARY_HEADER_SUFFIX))
                values.put(key, headers.get(Metadata.Key.of(key, Metadata.ASCII_STRING_MARSHALLER)));

        String version = values.get(FlightSqlContract.CONTRACT_VERSION_HEADER);
        if (version != null && !FlightSqlContract.SUPPORTED_CONTRACT_VERSIONS.contains(version.trim()))
            return reject(call, FlightErrorReason.UNSUPPORTED, "Contract version " + version + " is not supported; this node supports "
                                                               + FlightSqlContract.SUPPORTED_CONTRACT_VERSIONS);

        SocketAddress address = call.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
        InetSocketAddress remote = address instanceof InetSocketAddress ? (InetSocketAddress) address : null;
        String newBearerToken = null;
        Object principal;
        try
        {
            Object identity = identity(call, values.get(AUTHORIZATION), remote);
            if (call.getMethodDescriptor().getBareMethodName() != null && call.getMethodDescriptor().getBareMethodName().equals(HANDSHAKE))
            {
                newBearerToken = UUID.randomUUID().toString();
                bearerTokens.put(newBearerToken, identity);
            }
            principal = login.open(identity, remote);
        }
        catch (BulkReadException e)
        {
            return reject(call, e.reason, e.getMessage());
        }

        FlightRequest request = new FlightRequest(principal, remote, values);
        String token = newBearerToken;
        ServerCall<Q, R> forwarding = token == null ? call : new ForwardingServerCall.SimpleForwardingServerCall<>(call)
        {
            private boolean sentHeaders;

            @Override
            public void sendHeaders(Metadata responseHeaders)
            {
                sentHeaders = true;
                responseHeaders.put(AUTHORIZATION_KEY, "Bearer " + token);
                super.sendHeaders(responseHeaders);
            }

            @Override
            public void close(Status status, Metadata trailers)
            {
                // A handshake can complete with no message, so send the token in headers of its own.
                if (!sentHeaders)
                    sendHeaders(new Metadata());
                super.close(status, trailers);
            }
        };
        return Contexts.interceptCall(Context.current().withValue(FlightRequest.KEY, request), forwarding, headers, next);
    }

    private Object identity(ServerCall<?, ?> call, String authorization, InetSocketAddress remote)
    {
        if (authorization != null && authorization.regionMatches(true, 0, "Bearer ", 0, 7))
        {
            Object identity = bearerTokens.getIfPresent(authorization.substring(7).trim());
            if (identity == null)
                throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, "Unknown or expired bearer token; tokens are valid only on the node that issued them");
            return identity;
        }
        String user = null;
        String password = null;
        if (authorization != null && authorization.regionMatches(true, 0, "Basic ", 0, 6))
        {
            String decoded;
            try
            {
                decoded = new String(Base64.getDecoder().decode(authorization.substring(6).trim()), StandardCharsets.UTF_8);
            }
            catch (IllegalArgumentException e)
            {
                throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, "Malformed Basic credentials");
            }
            int colon = decoded.indexOf(':');
            if (colon < 0)
                throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, "Malformed Basic credentials");
            user = decoded.substring(0, colon);
            password = decoded.substring(colon + 1);
        }
        return login.authenticate(remote, certificates(call), user, password);
    }

    private static Certificate[] certificates(ServerCall<?, ?> call)
    {
        SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
        if (session == null)
            return null;
        try
        {
            return session.getPeerCertificates();
        }
        catch (SSLPeerUnverifiedException e)
        {
            return null;
        }
    }

    private static <Q, R> ServerCall.Listener<Q> reject(ServerCall<Q, R> call, FlightErrorReason reason, String message)
    {
        Metadata trailers = new Metadata();
        trailers.put(REASON_KEY, reason.reason);
        call.close(Status.fromCode(reason.grpcCode).withDescription(message), trailers);
        return new ServerCall.Listener<>() {};
    }
}
