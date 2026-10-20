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

import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.ErrorFlightMetadata;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;

import io.grpc.Status;

/**
 * The error reasons of the contract, sent in the {@code cassandra-error-reason} trailer, with their gRPC
 * codes.  Flight has no FAILED_PRECONDITION code, so {@link ErrorStatusInterceptor} sets it on the wire.
 */
public enum FlightErrorReason
{
    UNSUPPORTED("unsupported", FlightStatusCode.INVALID_ARGUMENT, Status.Code.INVALID_ARGUMENT),
    STALE_REPLICAS("stale_replicas", FlightStatusCode.INVALID_ARGUMENT, Status.Code.FAILED_PRECONDITION),
    OVERLOADED("overloaded", FlightStatusCode.RESOURCE_EXHAUSTED, Status.Code.RESOURCE_EXHAUSTED),
    UNAUTHENTICATED("unauthenticated", FlightStatusCode.UNAUTHENTICATED, Status.Code.UNAUTHENTICATED),
    UNAUTHORIZED("unauthorized", FlightStatusCode.UNAUTHORIZED, Status.Code.PERMISSION_DENIED),
    REPLICA_UNAVAILABLE("replica_unavailable", FlightStatusCode.UNAVAILABLE, Status.Code.UNAVAILABLE),
    READ_FAILURE("read_failure", FlightStatusCode.INTERNAL, Status.Code.INTERNAL),
    CLIENT_TOO_SLOW("client_too_slow", FlightStatusCode.TIMED_OUT, Status.Code.DEADLINE_EXCEEDED);

    /** The trailer value. */
    public final String reason;
    /** The Flight code the server raises. */
    public final FlightStatusCode flightCode;
    /** The gRPC code the client receives. */
    public final Status.Code grpcCode;

    FlightErrorReason(String reason, FlightStatusCode flightCode, Status.Code grpcCode)
    {
        this.reason = reason;
        this.flightCode = flightCode;
        this.grpcCode = grpcCode;
    }

    /** The exception to throw from a Flight call, with the reason in the trailer. */
    public FlightRuntimeException toException(String message)
    {
        ErrorFlightMetadata metadata = new ErrorFlightMetadata();
        metadata.insert(FlightSqlContract.ERROR_REASON_TRAILER, reason);
        return new CallStatus(flightCode, null, message, metadata).toRuntimeException();
    }

    /** The reason in a Flight exception's trailers, or null. */
    public static FlightErrorReason of(FlightRuntimeException e)
    {
        ErrorFlightMetadata metadata = e.status().metadata();
        String value = metadata == null ? null : metadata.get(FlightSqlContract.ERROR_REASON_TRAILER);
        return fromReason(value);
    }

    public static FlightErrorReason fromReason(String value)
    {
        if (value == null)
            return null;
        for (FlightErrorReason r : values())
            if (r.reason.equals(value))
                return r;
        return null;
    }
}
