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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.type.TypeReference;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.VectorSchemaRoot;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.utils.JsonUtils;

/**
 * Reads bulk read splits through a Flight SQL client, as the contract's clients do: prepare,
 * bind the split's values, GetFlightInfo, then DoGet; each row as its serialized CQL values, read
 * back from Arrow with {@link ArrowValueReader}, and each batch's metadata.
 */
final class BulkReadClient
{
    /** The rows and the batches of one DoGet. */
    static final class Split
    {
        final List<List<ByteBuffer>> rows = new ArrayList<>();
        final List<Integer> batchRows = new ArrayList<>();
        final List<Map<String, String>> batchMetadata = new ArrayList<>();
    }

    private final FlightTestClient client;
    private final CallOption[] options;

    BulkReadClient(FlightTestClient client, CallOption... options)
    {
        this.client = client;
        this.options = options;
    }

    /** Prepares {@code sql}, binds {@code values} (serialized CQL values, in marker order) and reads the split. */
    Split read(String sql, List<AbstractType<?>> outputTypes, List<ByteBuffer> values, List<AbstractType<?>> valueTypes,
               CallOption... doGetOptions) throws Exception
    {
        FlightSqlClient.PreparedStatement prepared = client.sql.prepare(sql, options);
        try (VectorSchemaRoot params = VectorSchemaRoot.create(prepared.getParameterSchema(), client.allocator))
        {
            params.allocateNew();
            for (int i = 0; i < values.size(); i++)
                ArrowValueWriter.create(valueTypes.get(i), params.getVector(i)).write(0, values.get(i));
            params.setRowCount(1);
            prepared.setParameters(params);
            FlightInfo info = prepared.execute(options);
            return stream(info, outputTypes, doGetOptions.length == 0 ? options : doGetOptions);
        }
        finally
        {
            prepared.close(options);
        }
    }

    private Split stream(FlightInfo info, List<AbstractType<?>> types, CallOption... doGetOptions) throws Exception
    {
        Split split = new Split();
        try (FlightStream stream = client.sql.getStream(info.getEndpoints().get(0).getTicket(), doGetOptions))
        {
            while (stream.next())
            {
                VectorSchemaRoot root = stream.getRoot();
                int rows = root.getRowCount();
                for (int r = 0; r < rows; r++)
                {
                    List<ByteBuffer> row = new ArrayList<>(types.size());
                    for (int c = 0; c < types.size(); c++)
                        row.add(ArrowValueReader.read(root.getVector(c), r, types.get(c)));
                    split.rows.add(row);
                }
                split.batchRows.add(rows);
                split.batchMetadata.add(metadata(stream.getLatestMetadata()));
            }
        }
        return split;
    }

    private static Map<String, String> metadata(ArrowBuf buf)
    {
        if (buf == null)
            return Map.of();
        byte[] bytes = new byte[(int) buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), bytes);
        try
        {
            return JsonUtils.JSON_OBJECT_MAPPER.readValue(new String(bytes, StandardCharsets.UTF_8), new TypeReference<Map<String, String>>() {});
        }
        catch (Exception e)
        {
            throw new AssertionError("batch metadata is not a JSON object of strings: " + new String(bytes, StandardCharsets.UTF_8), e);
        }
    }

    static String base64(ByteBuffer key)
    {
        return Base64.getEncoder().encodeToString(org.apache.cassandra.utils.ByteBufferUtil.getArray(key));
    }
}
