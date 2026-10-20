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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.cert.Certificate;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.IAuthenticator;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.AuthenticationException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.service.ClientState;

/**
 * Logs in Flight callers the way the native protocol does: through the configured {@link IAuthenticator}
 * and its SASL negotiator, so password, mTLS and mTLS with password fallback all work as they do for CQL.
 * Each call gets its own {@link ClientState}, with the role, DC and client address (CIDR) checks.
 */
public final class CassandraLogin implements FlightRequestInterceptor.Login
{
    @Override
    public Object authenticate(InetSocketAddress remote, Certificate[] certificates, String user, String password)
    {
        IAuthenticator authenticator = DatabaseDescriptor.getAuthenticator();
        if (!authenticator.requireAuthentication())
            return AuthenticatedUser.ANONYMOUS_USER;

        IAuthenticator.SaslNegotiator negotiator = authenticator.newSaslNegotiator(remote == null ? null : remote.getAddress(), certificates);
        try
        {
            negotiator.evaluateResponse(user == null ? new byte[0] : plain(user, password));
            if (!negotiator.isComplete())
                throw new AuthenticationException("Send Basic credentials on every call, or a client certificate");
            AuthenticatedUser authenticated = negotiator.getAuthenticatedUser();
            ClientMetrics.instance.markAuthSuccess(authenticated.getAuthenticationMode());
            return authenticated;
        }
        catch (AuthenticationException e)
        {
            ClientMetrics.instance.markAuthFailure(negotiator.getAuthenticationMode());
            throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, e.getMessage());
        }
    }

    /** SASL PLAIN: an empty authorization id, the user and the password, separated by NUL. */
    private static byte[] plain(String user, String password)
    {
        byte[] u = user.getBytes(StandardCharsets.UTF_8);
        byte[] p = (password == null ? "" : password).getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = ByteBuffer.allocate(u.length + p.length + 2);
        out.put((byte) 0).put(u).put((byte) 0).put(p);
        return out.array();
    }

    @Override
    public Object open(Object identity, InetSocketAddress remote)
    {
        ClientState state = ClientState.forExternalCalls(remote);
        try
        {
            state.login((AuthenticatedUser) identity);
            state.validateLogin();
        }
        catch (AuthenticationException e)
        {
            throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, e.getMessage());
        }
        catch (UnauthorizedException e)
        {
            throw new BulkReadException(FlightErrorReason.UNAUTHORIZED, e.getMessage());
        }
        catch (RequestExecutionException e)
        {
            throw new BulkReadException(FlightErrorReason.REPLICA_UNAVAILABLE, "Cannot check the login now: " + e.getMessage());
        }
        return state;
    }
}
