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

import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

/**
 * Sets the gRPC status code of the contract on an error that carries a {@code cassandra-error-reason}
 * trailer.  Flight maps its own codes to gRPC and has no FAILED_PRECONDITION, which
 * {@code stale_replicas} needs.
 */
public final class ErrorStatusInterceptor implements ServerInterceptor
{
    private static final Metadata.Key<String> REASON = Metadata.Key.of(FlightSqlContract.ERROR_REASON_TRAILER,
                                                                       Metadata.ASCII_STRING_MARSHALLER);

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next)
    {
        return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call)
        {
            @Override
            public void close(Status status, Metadata trailers)
            {
                FlightErrorReason reason = status.isOk() ? null : FlightErrorReason.fromReason(trailers.get(REASON));
                if (reason != null && status.getCode() != reason.grpcCode)
                    status = Status.fromCode(reason.grpcCode).withDescription(status.getDescription()).withCause(status.getCause());
                super.close(status, trailers);
            }
        }, headers);
    }
}
