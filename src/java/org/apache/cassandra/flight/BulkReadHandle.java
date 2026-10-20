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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The prepared statement handle and the ticket, both opaque to the client.
 *
 * <p>The handle carries the statement text and, after a bind, the bound values.  So a handle needs no
 * state on the node: splits of one job bind and run in parallel on one prepared statement, and a handle
 * stays valid after the node restarts.  The ticket adds the plan epoch and the start-after partition key
 * of the call that made it.
 */
public final class BulkReadHandle
{
    private static final byte HANDLE_VERSION = 1;
    private static final byte TICKET_VERSION = 1;

    public final String sql;
    /** The bound values in marker order, or empty before a bind. */
    public final List<ByteBuffer> values;

    public BulkReadHandle(String sql, List<ByteBuffer> values)
    {
        this.sql = sql;
        this.values = Collections.unmodifiableList(values);
    }

    public static BulkReadHandle unbound(String sql)
    {
        return new BulkReadHandle(sql, Collections.emptyList());
    }

    public boolean isBound()
    {
        return !values.isEmpty();
    }

    public byte[] serialize()
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(HANDLE_VERSION);
            out.writeUTF(sql);
            out.writeInt(values.size());
            for (ByteBuffer value : values)
                writeNullable(value, out);
            return out.toByteArray();
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    public static BulkReadHandle deserialize(byte[] bytes)
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            if (in.readByte() != HANDLE_VERSION)
                throw BulkReadException.unsupported("Unknown prepared statement handle version");
            String sql = in.readUTF();
            int count = in.readInt();
            List<ByteBuffer> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
                values.add(readNullable(in));
            return new BulkReadHandle(sql, values);
        }
        catch (IOException | RuntimeException e)
        {
            if (e instanceof BulkReadException)
                throw (BulkReadException) e;
            throw BulkReadException.unsupported("Malformed prepared statement handle");
        }
    }

    /** A ticket for one split: the bound handle, the plan epoch (or -1) and the start-after partition key (or null). */
    public static final class Ticket
    {
        public final BulkReadHandle handle;
        public final long epoch;
        public final ByteBuffer startAfterPartitionKey;

        public Ticket(BulkReadHandle handle, long epoch, ByteBuffer startAfterPartitionKey)
        {
            this.handle = handle;
            this.epoch = epoch;
            this.startAfterPartitionKey = startAfterPartitionKey;
        }

        public byte[] serialize()
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.writeByte(TICKET_VERSION);
                byte[] handleBytes = handle.serialize();
                out.writeInt(handleBytes.length);
                out.write(handleBytes);
                out.writeLong(epoch);
                writeNullable(startAfterPartitionKey, out);
                return out.toByteArray();
            }
            catch (IOException e)
            {
                throw new AssertionError(e);
            }
        }

        public static Ticket deserialize(byte[] bytes)
        {
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                if (in.readByte() != TICKET_VERSION)
                    throw BulkReadException.unsupported("Unknown ticket version");
                byte[] handleBytes = new byte[in.readInt()];
                in.readFully(handleBytes);
                long epoch = in.readLong();
                ByteBuffer startAfter = readNullable(in);
                return new Ticket(BulkReadHandle.deserialize(handleBytes), epoch, startAfter);
            }
            catch (IOException | RuntimeException e)
            {
                if (e instanceof BulkReadException)
                    throw (BulkReadException) e;
                throw BulkReadException.unsupported("Malformed ticket");
            }
        }
    }

    private static void writeNullable(ByteBuffer value, DataOutputBuffer out) throws IOException
    {
        out.writeBoolean(value != null);
        if (value != null)
            ByteBufferUtil.writeWithVIntLength(value, out);
    }

    private static ByteBuffer readNullable(DataInputBuffer in) throws IOException
    {
        if (!in.readBoolean())
            return null;
        return ByteBufferUtil.readWithVIntLength(in);
    }
}
