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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.ActionType;
import org.apache.arrow.flight.Criteria;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.PollInfo;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SchemaResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.IpcOption;

/**
 * Wraps a producer and records each DoGet stream that still holds Arrow memory when it tells the client
 * it has ended.  The client may stop the server and close its allocator as soon as it sees the end, so
 * a stream must free its vectors first.  Run one stream at a time: the check reads the allocator total.
 */
public final class StreamEndMemoryCheck implements FlightProducer
{
    private final FlightProducer producer;
    private final BufferAllocator allocator;
    public final List<String> failures = new CopyOnWriteArrayList<>();

    public StreamEndMemoryCheck(FlightProducer producer, BufferAllocator allocator)
    {
        this.producer = producer;
        this.allocator = allocator;
    }

    @Override
    public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener)
    {
        producer.getStream(context, ticket, new Listener(listener, allocator.getAllocatedMemory()));
    }

    @Override
    public void listFlights(CallContext context, Criteria criteria, StreamListener<FlightInfo> listener)
    {
        producer.listFlights(context, criteria, listener);
    }

    @Override
    public FlightInfo getFlightInfo(CallContext context, FlightDescriptor descriptor)
    {
        return producer.getFlightInfo(context, descriptor);
    }

    @Override
    public PollInfo pollFlightInfo(CallContext context, FlightDescriptor descriptor)
    {
        return producer.pollFlightInfo(context, descriptor);
    }

    @Override
    public SchemaResult getSchema(CallContext context, FlightDescriptor descriptor)
    {
        return producer.getSchema(context, descriptor);
    }

    @Override
    public Runnable acceptPut(CallContext context, FlightStream flightStream, StreamListener<PutResult> ackStream)
    {
        return producer.acceptPut(context, flightStream, ackStream);
    }

    @Override
    public void doExchange(CallContext context, FlightStream reader, ServerStreamListener writer)
    {
        producer.doExchange(context, reader, writer);
    }

    @Override
    public void doAction(CallContext context, Action action, StreamListener<Result> listener)
    {
        producer.doAction(context, action, listener);
    }

    @Override
    public void listActions(CallContext context, StreamListener<ActionType> listener)
    {
        producer.listActions(context, listener);
    }

    private final class Listener implements ServerStreamListener
    {
        private final ServerStreamListener listener;
        private final long allocatedBefore;

        Listener(ServerStreamListener listener, long allocatedBefore)
        {
            this.listener = listener;
            this.allocatedBefore = allocatedBefore;
        }

        private void check(String end)
        {
            long held = allocator.getAllocatedMemory() - allocatedBefore;
            if (held > 0)
                failures.add(held + " bytes were still allocated when the stream " + end);
        }

        @Override
        public void completed()
        {
            check("completed");
            listener.completed();
        }

        @Override
        public void error(Throwable t)
        {
            check("failed with " + t);
            listener.error(t);
        }

        @Override
        public boolean isCancelled()
        {
            return listener.isCancelled();
        }

        @Override
        public void setOnCancelHandler(Runnable handler)
        {
            listener.setOnCancelHandler(handler);
        }

        @Override
        public boolean isReady()
        {
            return listener.isReady();
        }

        @Override
        public void setOnReadyHandler(Runnable handler)
        {
            listener.setOnReadyHandler(handler);
        }

        @Override
        public void start(VectorSchemaRoot root, DictionaryProvider dictionaries, IpcOption option)
        {
            listener.start(root, dictionaries, option);
        }

        @Override
        public void putNext()
        {
            listener.putNext();
        }

        @Override
        public void putNext(ArrowBuf metadata)
        {
            listener.putNext(metadata);
        }

        @Override
        public void putMetadata(ArrowBuf metadata)
        {
            listener.putMetadata(metadata);
        }

        @Override
        public void setUseZeroCopy(boolean enabled)
        {
            listener.setUseZeroCopy(enabled);
        }
    }
}
