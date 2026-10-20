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

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.arrow.flight.sql.FlightSqlProducer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.DenseUnionVector;
import org.apache.arrow.vector.complex.ListVector;

/**
 * Writes a GetSqlInfo result: the standard Flight SQL entries and the Cassandra entries from id 10000.
 * arrow-java's SqlInfoBuilder has no way to add custom ids, so this writes the dense union itself.
 */
public final class SqlInfoWriter
{
    private static final byte STRING = 0;
    private static final byte BOOL = 1;
    private static final byte BIGINT = 2;
    private static final byte INT32 = 3;
    private static final byte STRING_LIST = 4;

    private final Map<Integer, Consumer<Row>> entries = new LinkedHashMap<>();

    public SqlInfoWriter string(int id, String value)
    {
        entries.put(id, row -> row.string(value));
        return this;
    }

    public SqlInfoWriter bool(int id, boolean value)
    {
        entries.put(id, row -> row.bool(value));
        return this;
    }

    public SqlInfoWriter bigint(int id, long value)
    {
        entries.put(id, row -> row.bigint(value));
        return this;
    }

    public SqlInfoWriter int32(int id, int value)
    {
        entries.put(id, row -> row.int32(value));
        return this;
    }

    public SqlInfoWriter stringList(int id, List<String> value)
    {
        entries.put(id, row -> row.stringList(value));
        return this;
    }

    /** The entries asked for, in that order, or all of them; unknown ids are left out. */
    public VectorSchemaRoot write(BufferAllocator allocator, List<Integer> ids)
    {
        VectorSchemaRoot root = VectorSchemaRoot.create(FlightSqlProducer.Schemas.GET_SQL_INFO_SCHEMA, allocator);
        root.allocateNew();
        UInt4Vector names = (UInt4Vector) root.getVector("info_name");
        DenseUnionVector values = (DenseUnionVector) root.getVector("value");
        int index = 0;
        for (int id : ids == null || ids.isEmpty() ? List.copyOf(entries.keySet()) : ids)
        {
            Consumer<Row> entry = entries.get(id);
            if (entry == null)
                continue;
            names.setSafe(index, id);
            entry.accept(new Row(values, index));
            index++;
        }
        values.setValueCount(index);
        root.setRowCount(index);
        return root;
    }

    private static final class Row
    {
        private final DenseUnionVector values;
        private final int index;

        Row(DenseUnionVector values, int index)
        {
            this.values = values;
            this.index = index;
        }

        private int child(byte typeId, org.apache.arrow.vector.ValueVector child)
        {
            values.setTypeId(index, typeId);
            int offset = child.getValueCount();
            while (index >= values.getOffsetBuffer().capacity() / DenseUnionVector.OFFSET_WIDTH)
                values.reAlloc();
            values.getOffsetBuffer().setInt((long) index * DenseUnionVector.OFFSET_WIDTH, offset);
            return offset;
        }

        void string(String value)
        {
            VarCharVector v = values.getVarCharVector(STRING);
            int offset = child(STRING, v);
            v.setSafe(offset, value.getBytes(StandardCharsets.UTF_8));
            v.setValueCount(offset + 1);
        }

        void bool(boolean value)
        {
            BitVector v = values.getBitVector(BOOL);
            int offset = child(BOOL, v);
            v.setSafe(offset, value ? 1 : 0);
            v.setValueCount(offset + 1);
        }

        void bigint(long value)
        {
            BigIntVector v = values.getBigIntVector(BIGINT);
            int offset = child(BIGINT, v);
            v.setSafe(offset, value);
            v.setValueCount(offset + 1);
        }

        void int32(int value)
        {
            IntVector v = values.getIntVector(INT32);
            int offset = child(INT32, v);
            v.setSafe(offset, value);
            v.setValueCount(offset + 1);
        }

        void stringList(List<String> list)
        {
            ListVector v = values.getList(STRING_LIST);
            int offset = child(STRING_LIST, v);
            VarCharVector items = (VarCharVector) v.getDataVector();
            int start = v.startNewValue(offset);
            for (int i = 0; i < list.size(); i++)
                items.setSafe(start + i, list.get(i).getBytes(StandardCharsets.UTF_8));
            v.endValue(offset, list.size());
            items.setValueCount(start + list.size());
            v.setValueCount(offset + 1);
        }
    }
}
