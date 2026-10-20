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
import java.util.Map;

import io.grpc.Context;

/** What the node knows about the caller of one Flight call: who logged in, from where, and the request headers. */
public final class FlightRequest
{
    static final Context.Key<FlightRequest> KEY = Context.key("cassandra.flight.request");

    /** The per-call login, for example a ClientState. */
    public final Object principal;
    public final InetSocketAddress remoteAddress;
    /** Request headers, keys in lower case. */
    public final Map<String, String> headers;

    FlightRequest(Object principal, InetSocketAddress remoteAddress, Map<String, String> headers)
    {
        this.principal = principal;
        this.remoteAddress = remoteAddress;
        this.headers = headers;
    }

    /** The request of the current call. */
    public static FlightRequest current()
    {
        FlightRequest request = KEY.get();
        if (request == null)
            throw new IllegalStateException("No Flight request in this context");
        return request;
    }

    public String header(String name)
    {
        return headers.get(name);
    }

    /** The plan epoch header, or -1 when absent. */
    public long planEpoch()
    {
        String value = header(FlightSqlContract.PLAN_EPOCH_HEADER);
        if (value == null)
            return -1;
        try
        {
            return Long.parseLong(value.trim());
        }
        catch (NumberFormatException e)
        {
            throw BulkReadException.unsupported("Malformed " + FlightSqlContract.PLAN_EPOCH_HEADER + " header: " + value);
        }
    }

    /** The start-after partition key header, or null when absent. */
    public java.nio.ByteBuffer startAfterPartitionKey()
    {
        String value = header(FlightSqlContract.START_AFTER_PARTITION_KEY_HEADER);
        if (value == null)
            return null;
        try
        {
            return java.nio.ByteBuffer.wrap(java.util.Base64.getDecoder().decode(value.trim()));
        }
        catch (IllegalArgumentException e)
        {
            throw BulkReadException.unsupported("Malformed " + FlightSqlContract.START_AFTER_PARTITION_KEY_HEADER + " header");
        }
    }
}
