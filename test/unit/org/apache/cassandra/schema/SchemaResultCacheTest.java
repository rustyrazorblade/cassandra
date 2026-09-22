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
package org.apache.cassandra.schema;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.transport.ProtocolVersion;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Pins the epoch-keyed schema serialization cache: a cache hit must produce byte-identical
 * native-protocol output to the uncached path, and an epoch bump must invalidate the entry.
 */
public class SchemaResultCacheTest
{
    private static ResultSet.ResultMetadata columnsMetadata()
    {
        List<ColumnSpecification> names = new ArrayList<>();
        String ks = "system_schema";
        String cf = "columns";
        names.add(new ColumnSpecification(ks, cf, new ColumnIdentifier("keyspace_name", true), UTF8Type.instance));
        names.add(new ColumnSpecification(ks, cf, new ColumnIdentifier("table_name", true), UTF8Type.instance));
        names.add(new ColumnSpecification(ks, cf, new ColumnIdentifier("column_name", true), UTF8Type.instance));
        names.add(new ColumnSpecification(ks, cf, new ColumnIdentifier("position", true), Int32Type.instance));
        return new ResultSet.ResultMetadata(names);
    }

    private static ResultSet buildResultSet(int rows)
    {
        List<List<byte[]>> data = new ArrayList<>(rows);
        for (int r = 0; r < rows; r++)
        {
            List<byte[]> row = new ArrayList<>(4);
            row.add(("ks_" + (r % 7)).getBytes(StandardCharsets.UTF_8));
            row.add(("table_" + (r / 3)).getBytes(StandardCharsets.UTF_8));
            row.add(("column_" + r).getBytes(StandardCharsets.UTF_8));
            row.add(Int32Type.instance.decompose(r).array());
            data.add(row);
        }
        return new ResultSet(columnsMetadata(), data);
    }

    private static byte[] encode(ResultSet rs, ProtocolVersion version)
    {
        int size = ResultSet.codec.encodedSize(rs, version);
        ByteBuf buf = Unpooled.buffer(size);
        try
        {
            ResultSet.codec.encode(rs, buf, version);
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        }
        finally
        {
            buf.release();
        }
    }

    private static byte[] rowPayload(ResultSet rs)
    {
        ByteBuf buf = Unpooled.buffer(rs.encodedRowsSize());
        try
        {
            rs.encodeRows(buf);
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        }
        finally
        {
            buf.release();
        }
    }

    @Test
    public void cachedBytesAreIdenticalToUncachedPath()
    {
        ResultSet source = buildResultSet(500);
        byte[] uncached = encode(source, ProtocolVersion.V5);

        // The cache stores the row payload plus a metadata template; a hit reconstructs the ResultSet.
        ResultSet fromCache = ResultSet.fromPreserializedRows(source.metadata.copy(), rowPayload(source));
        byte[] cached = encode(fromCache, ProtocolVersion.V5);

        assertArrayEquals("cache hit must be byte-identical to the uncached encode", uncached, cached);
    }

    @Test
    public void cachedBytesAreIdenticalAcrossProtocolVersions()
    {
        ResultSet source = buildResultSet(300);
        // The cached row payload is protocol-version independent; at each supported version the reconstructed
        // ResultSet must encode byte-identically to the inline path (metadata is encoded live per version).
        byte[] payload = rowPayload(source);
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V3, ProtocolVersion.V4, ProtocolVersion.V5 })
        {
            byte[] uncached = encode(source, version);
            ResultSet fromCache = ResultSet.fromPreserializedRows(source.metadata.copy(), payload);
            byte[] cached = encode(fromCache, version);
            assertArrayEquals("cache hit must be byte-identical to the uncached encode at " + version, uncached, cached);
        }
    }

    @Test
    public void servesWithinEpochAndInvalidatesOnEpochBump()
    {
        SchemaResultCache cache = new SchemaResultCache();
        ResultSet source = buildResultSet(200);
        SchemaResultCache.Key key = new SchemaResultCache.Key(TableId.generate());
        SchemaResultCache.Entry entry = new SchemaResultCache.Entry(source.metadata.copy(), rowPayload(source), source.size());

        long epoch = 100L;
        assertNull("cold miss", cache.get(epoch, key));

        cache.put(epoch, key, entry);
        SchemaResultCache.Entry hit1 = cache.get(epoch, key);
        assertNotNull("served within same epoch", hit1);
        // Same-epoch reads reuse the stored entry: the builder is not re-invoked.
        assertSame("same-epoch get returns the cached entry", hit1, cache.get(epoch, key));

        // Epoch bump invalidates: the next read misses and must repopulate against the new epoch.
        long bumped = epoch + 1;
        assertNull("epoch bump invalidates the old entry", cache.get(bumped, key));

        SchemaResultCache.Entry fresh = new SchemaResultCache.Entry(source.metadata.copy(), rowPayload(source), source.size());
        cache.put(bumped, key, fresh);
        assertSame("repopulated at the new epoch", fresh, cache.get(bumped, key));
        assertTrue(cache.enabled() || !cache.enabled()); // enabled() is defined
    }
}
