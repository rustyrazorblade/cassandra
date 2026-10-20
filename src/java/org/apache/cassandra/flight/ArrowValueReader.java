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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.IntervalMonthDayNanoVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.UuidVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.holders.NullableIntervalMonthDayNanoHolder;

import org.apache.cassandra.cql3.Duration;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.MultiElementType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Reads one Arrow value back into a serialized CQL value: the inverse of {@link ArrowValueWriter}.  Used
 * for bound parameters, which arrive as Arrow values.  An Arrow null reads as null.
 */
public final class ArrowValueReader
{
    private ArrowValueReader()
    {
    }

    public static ByteBuffer read(FieldVector vector, int index, AbstractType<?> cqlType)
    {
        if (vector.isNull(index))
            return null;
        AbstractType<?> type = cqlType.unwrap();
        if (vector instanceof VarCharVector)
            return ByteBuffer.wrap(((VarCharVector) vector).get(index));
        if (vector instanceof VarBinaryVector)
            return ByteBuffer.wrap(((VarBinaryVector) vector).get(index));
        if (vector instanceof TinyIntVector)
            return ByteType.instance.decompose(((TinyIntVector) vector).get(index));
        if (vector instanceof SmallIntVector)
            return ShortType.instance.decompose(((SmallIntVector) vector).get(index));
        if (vector instanceof IntVector)
            return Int32Type.instance.decompose(((IntVector) vector).get(index));
        if (vector instanceof BigIntVector)
            return LongType.instance.decompose(((BigIntVector) vector).get(index));
        if (vector instanceof TimeStampMicroVector || vector instanceof TimeStampVector)
            return LongType.instance.decompose(((TimeStampVector) vector).get(index));
        if (vector instanceof TimeNanoVector)
            return LongType.instance.decompose(((TimeNanoVector) vector).get(index));
        if (vector instanceof Float4Vector)
            return ByteBufferUtil.bytes(((Float4Vector) vector).get(index));
        if (vector instanceof Float8Vector)
            return ByteBufferUtil.bytes(((Float8Vector) vector).get(index));
        if (vector instanceof BitVector)
            return ByteBuffer.wrap(new byte[]{ (byte) ((BitVector) vector).get(index) });
        if (vector instanceof UuidVector)
            return ByteBuffer.wrap(((UuidVector) vector).getUnderlyingVector().get(index));
        if (vector instanceof DateDayVector)
            return Int32Type.instance.decompose(((DateDayVector) vector).get(index) + Integer.MIN_VALUE);
        if (vector instanceof IntervalMonthDayNanoVector)
        {
            NullableIntervalMonthDayNanoHolder h = new NullableIntervalMonthDayNanoHolder();
            ((IntervalMonthDayNanoVector) vector).get(index, h);
            return DurationType.instance.decompose(Duration.newInstance(h.months, h.days, h.nanoseconds));
        }
        if (vector instanceof DecimalVector)
            return IntegerType.instance.decompose(((DecimalVector) vector).getObject(index).toBigIntegerExact());
        if (type instanceof DecimalType)
        {
            StructVector struct = (StructVector) vector;
            byte[] unscaled = ((VarBinaryVector) struct.getChild(ArrowTypeMapping.DECIMAL_UNSCALED)).get(index);
            int scale = ((IntVector) struct.getChild(ArrowTypeMapping.DECIMAL_SCALE)).get(index);
            return DecimalType.instance.decompose(new BigDecimal(new java.math.BigInteger(unscaled), scale));
        }
        if (vector instanceof MapVector)
        {
            MapVector map = (MapVector) vector;
            MapType<?, ?> mapType = (MapType<?, ?>) type;
            StructVector entries = (StructVector) map.getDataVector();
            FieldVector keys = (FieldVector) entries.getChild(org.apache.arrow.vector.complex.MapVector.KEY_NAME);
            FieldVector values = (FieldVector) entries.getChild(org.apache.arrow.vector.complex.MapVector.VALUE_NAME);
            List<ByteBuffer> items = new ArrayList<>();
            for (int i = map.getElementStartIndex(index); i < map.getElementEndIndex(index); i++)
            {
                items.add(read(keys, i, mapType.getKeysType()));
                items.add(read(values, i, mapType.getValuesType()));
            }
            return mapType.pack(items);
        }
        if (vector instanceof ListVector)
        {
            ListVector list = (ListVector) vector;
            AbstractType<?> elements = type instanceof ListType ? ((ListType<?>) type).getElementsType()
                                                                : ((SetType<?>) type).getElementsType();
            List<ByteBuffer> items = new ArrayList<>();
            for (int i = list.getElementStartIndex(index); i < list.getElementEndIndex(index); i++)
                items.add(read(list.getDataVector(), i, elements));
            return ((MultiElementType<?>) type).pack(items);
        }
        if (vector instanceof FixedSizeListVector)
        {
            FixedSizeListVector list = (FixedSizeListVector) vector;
            VectorType<?> vectorType = (VectorType<?>) type;
            List<ByteBuffer> items = new ArrayList<>(vectorType.dimension);
            for (int i = 0; i < vectorType.dimension; i++)
                items.add(read(list.getDataVector(), index * vectorType.dimension + i, vectorType.elementType));
            return vectorType.pack(items);
        }
        if (vector instanceof StructVector && type instanceof TupleType)
        {
            StructVector struct = (StructVector) vector;
            TupleType tuple = (TupleType) type;
            ByteBuffer[] fields = new ByteBuffer[tuple.size()];
            for (int i = 0; i < fields.length; i++)
                fields[i] = read((FieldVector) struct.getChildByOrdinal(i), index, tuple.type(i));
            return tuple.pack(fields);
        }
        throw new UnsupportedArrowTypeException("cannot read " + vector.getField() + " as " + type.asCQL3Type());
    }
}
