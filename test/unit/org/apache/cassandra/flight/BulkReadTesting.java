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
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The reference of the bulk read tests: the CQL read of the same statement at CL ONE on this node,
 * at the same {@code nowInSec}, with cursor reads and cursor range reads turned off for it, so it
 * runs on the iterator path.  The bulk reader itself never runs it.
 */
final class BulkReadTesting
{
    private BulkReadTesting()
    {
    }

    /** The rows and the column types of a CQL read. */
    static final class Reference
    {
        final List<List<ByteBuffer>> rows = new ArrayList<>();
        final List<AbstractType<?>> types = new ArrayList<>();
    }

    /** The statement as CQL: the bulk read text with ALLOW FILTERING. */
    static SelectStatement cql(String sql)
    {
        return (SelectStatement) QueryProcessor.parseStatement(sql + " ALLOW FILTERING").prepare(ClientState.forInternalCalls());
    }

    /** The CQL read of {@code sql} with {@code values} on the iterator path; values written as the bulk reader writes them. */
    static Reference reference(String sql, List<ByteBuffer> values, long nowInSec)
    {
        boolean reads = DatabaseDescriptor.cursorReadsEnabled();
        boolean ranges = DatabaseDescriptor.cursorRangeReadsEnabled();
        DatabaseDescriptor.setCursorReadsEnabled(false);
        DatabaseDescriptor.setCursorRangeReadsEnabled(false);
        try
        {
            SelectStatement select = cql(sql);
            ResultMessage.Rows result = select.executeInternal(QueryState.forInternalCalls(),
                                                               QueryOptions.forInternalCalls(ConsistencyLevel.ONE, values),
                                                               nowInSec, Dispatcher.RequestTime.forImmediateExecution());
            Reference reference = new Reference();
            for (ColumnSpecification spec : result.result.metadata.names)
                reference.types.add(spec.type);
            for (List<byte[]> row : result.result.rows)
            {
                List<ByteBuffer> normalized = new ArrayList<>(row.size());
                for (int i = 0; i < row.size(); i++)
                    normalized.add(normalize(row.get(i) == null ? null : ByteBuffer.wrap(row.get(i)), reference.types.get(i)));
                reference.rows.add(normalized);
            }
            return reference;
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(reads);
            DatabaseDescriptor.setCursorRangeReadsEnabled(ranges);
        }
    }

    /** A zero-length value of a type whose Arrow form has no empty value is null in Arrow (contract section 9). */
    private static ByteBuffer normalize(ByteBuffer value, AbstractType<?> type)
    {
        if (value == null || value.hasRemaining())
            return value;
        AbstractType<?> t = type.unwrap();
        boolean keepsEmpty = t instanceof AsciiType || t instanceof UTF8Type || t instanceof BytesType
                             || t instanceof IntegerType || t instanceof InetAddressType;
        return keepsEmpty ? value : null;
    }

    /** Fails with the first row that differs. */
    static void assertRowsEqual(String what, List<AbstractType<?>> types, List<List<ByteBuffer>> expected, List<List<ByteBuffer>> actual)
    {
        int n = Math.min(expected.size(), actual.size());
        for (int i = 0; i < n; i++)
            if (!expected.get(i).equals(actual.get(i)))
                throw new AssertionError(String.format("%s: row %d differs%n  CQL:       %s%n  bulk read: %s", what, i,
                                                       show(types, expected.get(i)), show(types, actual.get(i))));
        if (expected.size() != actual.size())
            throw new AssertionError(String.format("%s: %d rows from CQL, %d from the bulk read; first extra: %s", what,
                                                   expected.size(), actual.size(),
                                                   show(types, expected.size() > n ? expected.get(n) : actual.get(n))));
    }

    static String show(List<AbstractType<?>> types, List<ByteBuffer> row)
    {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < row.size(); i++)
        {
            if (i > 0)
                sb.append(", ");
            ByteBuffer v = row.get(i);
            if (v == null)
                sb.append("null");
            else
            {
                try
                {
                    sb.append(types.get(i).getString(v));
                }
                catch (RuntimeException e)
                {
                    sb.append("0x").append(ByteBufferUtil.bytesToHex(v));
                }
            }
        }
        return sb.append(']').toString();
    }
}
