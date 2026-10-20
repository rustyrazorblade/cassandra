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

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.cassandra.schema.TableMetadata;

/**
 * What {@link BulkReadFlightSqlProducer} needs from a node: the schema, the permission checks, the
 * replica check and the reads.  The node implements it; the mock server implements it from the golden
 * fixtures.
 */
public interface BulkReadBackend
{
    String serverName();

    String serverVersion();

    /** The partitioner class name, for GetSqlInfo. */
    String partitioner();

    /** How many splits the node runs at once. */
    int bulkReadSlots();

    /** The features entry of GetSqlInfo. */
    List<String> features();

    /** The keyspaces, in name order. */
    List<String> keyspaces();

    /** The tables of a keyspace, in name order. */
    Iterable<TableMetadata> tables(String keyspace);

    /** The table, or null. */
    TableMetadata table(String keyspace, String table);

    /**
     * Rejects with {@code unsupported} a statement the v1 rules allow but this node cannot serve.
     * Called when the statement is prepared and when a split is planned.
     */
    default void validate(BulkReadStatement statement)
    {
    }

    /** The pushed filter operators entry of GetSqlInfo: the operators this node filters on. */
    default List<String> pushedFilterOperators()
    {
        return FlightSqlContract.PUSHED_FILTER_OPERATORS;
    }

    /** Checks that the caller may read the statement's columns (SELECT, and UNMASK for masked columns). */
    void authorize(FlightRequest request, BulkReadStatement statement);

    /** Rejects with {@code stale_replicas} when the replicas of the range changed since the plan's epoch. */
    void checkReplicas(BulkReadStatement statement, long rangeStart, long rangeEnd, long planEpoch);

    /** Streams the split.  Values are the bound values in marker order. */
    void read(FlightRequest request, BulkReadStatement statement, List<ByteBuffer> values, BulkReadHandle.Ticket ticket,
              BufferAllocator allocator, ServerStreamListener listener);

    /** A statement on a virtual table, such as system_views.bulk_read_splits. */
    interface VirtualStatement
    {
        Schema resultSchema();

        Schema parameterSchema();

        List<org.apache.cassandra.db.marshal.AbstractType<?>> parameterTypes();
    }

    VirtualStatement prepareVirtual(FlightRequest request, String sql, TableMetadata table);

    void readVirtual(FlightRequest request, VirtualStatement statement, List<ByteBuffer> values, BufferAllocator allocator,
                     ServerStreamListener listener);
}
