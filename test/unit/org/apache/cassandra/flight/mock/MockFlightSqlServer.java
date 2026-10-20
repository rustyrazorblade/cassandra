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
package org.apache.cassandra.flight.mock;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.flight.BulkReadException;
import org.apache.cassandra.flight.BulkReadFlightSqlProducer;
import org.apache.cassandra.flight.ErrorStatusInterceptor;
import org.apache.cassandra.flight.FlightErrorReason;
import org.apache.cassandra.flight.FlightRequest;
import org.apache.cassandra.flight.FlightRequestInterceptor;

import io.grpc.netty.NettyServerBuilder;

/**
 * A mock of the Cassandra bulk read Flight SQL server for client development.  It serves the golden
 * fixtures (keyspace {@code fixtures}), system_views.bulk_read_splits and system_views.range_replicas, the
 * catalog calls and prepared statements, with the server's own mapping, statement rules, handles and error
 * reasons.
 *
 * <p>Errors are injected with the request header {@value #INJECT_HEADER}: a contract reason such as
 * {@code stale_replicas}, optionally with the call that fails, as {@code reason@call} where call is
 * {@code prepare}, {@code bind}, {@code info} or {@code get}.  Without a call, {@code unsupported} fails the
 * prepare, {@code stale_replicas} and {@code unauthorized} fail GetFlightInfo, {@code unauthenticated} fails
 * every call, and the other reasons fail DoGet.  {@value #SLOW_STREAM} waits {@value #DELAY_HEADER}
 * milliseconds (default 1000) between batches, and {@value #FAIL_MID_STREAM} fails with
 * {@code read_failure} after the first batch.
 *
 * <p>Usage: {@code MockFlightSqlServer [--host 0.0.0.0] [--port 9044] [--user cassandra] [--password cassandra]
 * [--splits 4] [--batch-rows 2] [--advertise host:port] [--tls-cert cert.pem --tls-key key.pem]}
 */
public final class MockFlightSqlServer implements AutoCloseable
{
    public static final String INJECT_HEADER = "cassandra-mock-inject";
    public static final String DELAY_HEADER = "cassandra-mock-delay-ms";
    public static final String SLOW_STREAM = "slow_stream";
    public static final String FAIL_MID_STREAM = "fail_mid_stream";

    private final BufferAllocator allocator;
    private final FlightServer server;
    public final MockBackend backend;

    public MockFlightSqlServer(Location location, String user, String password, int splits, int batchRows,
                               List<String> advertise, File tlsCert, File tlsKey) throws IOException
    {
        this(location, user, password, splits, batchRows, advertise, tlsCert, tlsKey, new MockBackend(splits, advertise, batchRows));
    }

    public MockFlightSqlServer(Location location, String user, String password, int splits, int batchRows,
                               List<String> advertise, File tlsCert, File tlsKey, MockBackend backend) throws IOException
    {
        this.allocator = new RootAllocator();
        this.backend = backend;
        FlightRequestInterceptor requests = new FlightRequestInterceptor(new FixedLogin(user, password));
        ErrorStatusInterceptor errors = new ErrorStatusInterceptor();
        Consumer<NettyServerBuilder> interceptors = builder -> builder.intercept(errors).intercept(requests);
        FlightServer.Builder builder = FlightServer.builder(allocator, location, new MockProducer(allocator, backend))
                                                   .transportHint("grpc.builderConsumer", interceptors);
        if (tlsCert != null)
            builder.useTls(tlsCert, tlsKey);
        this.server = builder.build().start();
    }

    public int port()
    {
        return server.getPort();
    }

    @Override
    public void close() throws InterruptedException
    {
        server.shutdown();
        server.awaitTermination();
        server.close();
        allocator.close();
    }

    public static void main(String[] args) throws Exception
    {
        DatabaseDescriptor.clientInitialization();
        String host = "0.0.0.0";
        int port = 9044;
        String user = "cassandra";
        String password = "cassandra";
        int splits = 4;
        int batchRows = 2;
        String advertise = null;
        File cert = null;
        File key = null;
        for (int i = 0; i < args.length; i += 2)
        {
            String value = args[i + 1];
            switch (args[i])
            {
                case "--host": host = value; break;
                case "--port": port = Integer.parseInt(value); break;
                case "--user": user = value; break;
                case "--password": password = value; break;
                case "--splits": splits = Integer.parseInt(value); break;
                case "--batch-rows": batchRows = Integer.parseInt(value); break;
                case "--advertise": advertise = value; break;
                case "--tls-cert": cert = new File(value); break;
                case "--tls-key": key = new File(value); break;
                default: throw new IllegalArgumentException("Unknown option " + args[i]);
            }
        }
        if (advertise == null)
            advertise = "localhost:" + port;
        Location location = cert == null ? Location.forGrpcInsecure(host, port) : Location.forGrpcTls(host, port);
        MockFlightSqlServer server = new MockFlightSqlServer(location, user, password, splits, batchRows,
                                                             new ArrayList<>(Arrays.asList(advertise.split(","))), cert, key);
        System.out.println("Bulk read mock Flight SQL server on " + location.getUri() + ", advertised as " + advertise);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try
            {
                server.close();
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }));
        Thread.currentThread().join();
    }

    /** Basic credentials, or any client certificate when the server runs mTLS. */
    static final class FixedLogin implements FlightRequestInterceptor.Login
    {
        private final String user;
        private final String password;

        FixedLogin(String user, String password)
        {
            this.user = user;
            this.password = password;
        }

        @Override
        public Object authenticate(InetSocketAddress remote, Certificate[] certificates, String user, String password)
        {
            if (user == null)
            {
                if (certificates != null && certificates.length > 0)
                    return "certificate";
                throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, "Send Basic credentials on every call");
            }
            if (!this.user.equals(user) || !this.password.equals(password))
                throw new BulkReadException(FlightErrorReason.UNAUTHENTICATED, "Provided username and/or password are incorrect");
            return user;
        }

        @Override
        public Object open(Object identity, InetSocketAddress remote)
        {
            return identity;
        }
    }

    /** The shared producer, with error injection. */
    static final class MockProducer extends BulkReadFlightSqlProducer
    {
        MockProducer(BufferAllocator allocator, MockBackend backend)
        {
            super(allocator, backend);
        }

        private static void inject(String call)
        {
            String value = FlightRequest.current().header(INJECT_HEADER);
            if (value == null || value.equals(SLOW_STREAM) || value.equals(FAIL_MID_STREAM))
                return;
            int at = value.indexOf('@');
            String reasonName = at < 0 ? value : value.substring(0, at);
            FlightErrorReason reason = FlightErrorReason.fromReason(reasonName);
            if (reason == null)
                throw FlightErrorReason.UNSUPPORTED.toException("Unknown " + INJECT_HEADER + " value " + value);
            String target = at >= 0 ? value.substring(at + 1) : defaultCall(reason);
            if (target.equals("any") || target.equals(call))
                throw reason.toException("Injected " + reason.reason + " at " + call);
        }

        private static String defaultCall(FlightErrorReason reason)
        {
            switch (reason)
            {
                case UNSUPPORTED: return "prepare";
                case STALE_REPLICAS:
                case UNAUTHORIZED: return "info";
                case UNAUTHENTICATED: return "any";
                default: return "get";
            }
        }

        @Override
        public void createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest request, CallContext context, StreamListener<Result> listener)
        {
            try
            {
                inject("prepare");
            }
            catch (RuntimeException e)
            {
                listener.onError(e);
                return;
            }
            super.createPreparedStatement(request, context, listener);
        }

        @Override
        public Runnable acceptPutPreparedStatementQuery(FlightSql.CommandPreparedStatementQuery command, CallContext context,
                                                        FlightStream flightStream, StreamListener<PutResult> ackStream)
        {
            try
            {
                inject("bind");
            }
            catch (RuntimeException e)
            {
                return () -> ackStream.onError(e);
            }
            return super.acceptPutPreparedStatementQuery(command, context, flightStream, ackStream);
        }

        @Override
        public FlightInfo getFlightInfoPreparedStatement(FlightSql.CommandPreparedStatementQuery command, CallContext context, FlightDescriptor descriptor)
        {
            inject("info");
            return super.getFlightInfoPreparedStatement(command, context, descriptor);
        }

        @Override
        public void getStreamStatement(FlightSql.TicketStatementQuery ticket, CallContext context, ServerStreamListener listener)
        {
            try
            {
                inject("get");
            }
            catch (RuntimeException e)
            {
                listener.error(e);
                return;
            }
            super.getStreamStatement(ticket, context, listener);
        }
    }
}
