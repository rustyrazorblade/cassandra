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

import java.io.IOException;
import java.net.InetAddress;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.security.ISslContextFactory;
import org.apache.cassandra.security.SSLFactory;
import org.apache.cassandra.service.NativeTransportService;
import org.apache.cassandra.transport.Server;
import org.apache.cassandra.utils.FBUtilities;

import io.grpc.netty.NettyServerBuilder;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.ServerChannel;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.ssl.SslContext;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * The Arrow Flight SQL server for bulk reads.  It is created only when {@code start_flight_sql} is true,
 * so nothing is allocated otherwise.  It binds on rpc_address and {@code flight_sql_port}, runs on the
 * native transport's netty event loops when they exist, takes TLS from {@code client_encryption_options},
 * and logs in callers through the configured authenticator.
 */
public final class FlightSqlService
{
    private static final Logger logger = LoggerFactory.getLogger(FlightSqlService.class);

    public static final String REQUEST_STAGE = "Flight-SQL-Requests";

    private final BufferAllocator allocator;
    private final BulkReadStage stage;
    private final ExecutorPlus requests;
    private final EventLoopGroup ownEventLoops;
    private final FlightServer server;

    private FlightSqlService(EventLoopGroup sharedEventLoops) throws IOException
    {
        boolean epoll = NativeTransportService.useEpoll();
        EventLoopGroup eventLoops = sharedEventLoops != null ? sharedEventLoops : Server.newWorkerGroup(epoll);
        this.ownEventLoops = sharedEventLoops != null ? null : eventLoops;
        this.stage = new BulkReadStage(DatabaseDescriptor.getConcurrentBulkReads());
        this.requests = executorFactory().withJmxInternal()
                                         .configurePooled(REQUEST_STAGE, Math.max(2, FBUtilities.getAvailableProcessors()))
                                         .withKeepAlive()
                                         .build();
        this.allocator = new RootAllocator();
        PlacementHistory.instance();

        SslContext sslContext = sslContext();
        FlightRequestInterceptor requestInterceptor = new FlightRequestInterceptor(new CassandraLogin());
        ErrorStatusInterceptor errorInterceptor = new ErrorStatusInterceptor();
        Consumer<NettyServerBuilder> configure = builder -> {
            if (sslContext != null)
                builder.sslContext(sslContext);
            builder.intercept(errorInterceptor).intercept(requestInterceptor);
        };
        Class<? extends ServerChannel> channelType = epoll ? EpollServerSocketChannel.class : NioServerSocketChannel.class;

        InetAddress address = DatabaseDescriptor.getRpcAddress();
        Location location = Location.forGrpcInsecure(address.getHostAddress(), DatabaseDescriptor.getFlightSqlPort());
        BulkReadFlightSqlProducer producer = new BulkReadFlightSqlProducer(allocator, new CassandraBackend(stage));
        this.server = FlightServer.builder(allocator, location, producer)
                                  .executor(requests)
                                  // room for the next batch while the last one is sent, so the split does not wait for each batch to drain
                                  .backpressureThreshold((int) Math.min(Integer.MAX_VALUE, 2 * DatabaseDescriptor.getBulkReadBatchSize()))
                                  .transportHint("grpc.builderConsumer", configure)
                                  .transportHint("netty.channelType", channelType)
                                  .transportHint("netty.bossEventLoopGroup", eventLoops)
                                  .transportHint("netty.workerEventLoopGroup", eventLoops)
                                  .build();
    }

    /** TLS from client_encryption_options, with ALPN for HTTP/2, or null when client encryption is off. */
    private static SslContext sslContext() throws IOException
    {
        EncryptionOptions.ClientEncryptionOptions options = DatabaseDescriptor.getNativeProtocolEncryptionOptions();
        if (options == null || options.tlsEncryptionPolicy() == EncryptionOptions.TlsEncryptionPolicy.UNENCRYPTED)
            return null;
        // gRPC cannot serve plain and TLS connections on one port, so an optional policy also means TLS here.
        ApplicationProtocolConfig alpn = new ApplicationProtocolConfig(ApplicationProtocolConfig.Protocol.ALPN,
                                                                       ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
                                                                       ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
                                                                       ApplicationProtocolNames.HTTP_2);
        return options.sslContextFactoryInstance.createNettySslContext(options.getClientAuth(), ISslContextFactory.SocketType.SERVER,
                                                                       SSLFactory.LoggingCipherSuiteFilter.QUIET_FILTER, alpn);
    }

    /**
     * Starts the server.  Call only when {@code start_flight_sql} is true.
     *
     * @param sharedEventLoops the native transport's event loops, or null to make our own
     */
    public static FlightSqlService start(EventLoopGroup sharedEventLoops) throws IOException
    {
        FlightSqlService service = new FlightSqlService(sharedEventLoops);
        try
        {
            service.server.start();
        }
        catch (IOException | RuntimeException e)
        {
            service.close();
            throw e;
        }
        logger.info("Arrow Flight SQL server for bulk reads listening on {}:{} ({} bulk read slots)",
                    DatabaseDescriptor.getRpcAddress().getHostAddress(), service.server.getPort(), service.stage.threads);
        return service;
    }

    public int port()
    {
        return server.getPort();
    }

    public BulkReadStage stage()
    {
        return stage;
    }

    public void stop()
    {
        close();
        logger.info("Arrow Flight SQL server stopped");
    }

    private void close()
    {
        try
        {
            server.shutdown();
            if (!server.awaitTermination(5, TimeUnit.SECONDS))
                server.close();
            stage.shutdown();
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        requests.shutdownNow();
        if (ownEventLoops != null)
            ownEventLoops.shutdownGracefully(0, 5, TimeUnit.SECONDS).awaitUninterruptibly();
        try
        {
            allocator.close();
        }
        catch (IllegalStateException e)
        {
            logger.warn("Arrow memory was still allocated when the Flight SQL server stopped: {}", e.getMessage());
        }
    }
}
