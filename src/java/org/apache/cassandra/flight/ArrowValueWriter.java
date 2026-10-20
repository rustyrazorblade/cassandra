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
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.BaseVariableWidthVector;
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
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.UuidVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.DateType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.memory.MemoryUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * Writes serialized CQL values into the Arrow vector of {@link ArrowTypeMapping}.  One writer is made
 * per vector and reused for every row.
 *
 * <p>A null value is written as null.  So is a zero-length value of a type whose Arrow form cannot hold
 * an empty value: the fixed-width types, decimal, duration, collections, tuples, UDTs and vectors.
 * Text, blob, varint and inet keep a zero-length value as a zero-length value.
 *
 * <p>A value can come from a {@link ByteBuffer}, a byte array, native memory or a stream, in its CQL
 * serialized form.  Fixed-width values are decoded into the vector; variable-width values are copied
 * into its data buffer once; collections, tuples and UDTs are read in place, with no object per
 * element.
 *
 * <p>Each index is written once, in increasing order, with a value or a null.  {@link #rollback}
 * drops what was written at an index and after it, so the next value written is the one at that index
 * again.  The vectors are not cleared between batches: every write sets or clears the validity bit,
 * and variable-width offsets are written from the last set index.
 */
public abstract class ArrowValueWriter
{
    protected final FieldVector vector;
    private byte[] scratch;

    protected ArrowValueWriter(FieldVector vector)
    {
        this.vector = vector;
    }

    /** Writes the value, or null, at the index.  The value's position and limit are not changed. */
    public final void write(int index, ByteBuffer value)
    {
        if (value == null)
        {
            writeNull(index);
            return;
        }
        int length = value.remaining();
        if (length == 0 && !keepsEmpty())
            writeNull(index);
        else if (value.hasArray())
            writeValue(index, value.array(), value.arrayOffset() + value.position(), length);
        else if (value.isDirect())
            writeValueFromMemory(index, MemoryUtil.getAddress(value) + value.position(), length);
        else
        {
            byte[] bytes = scratch(length);
            value.duplicate().get(bytes, 0, length);
            writeValue(index, bytes, 0, length);
        }
    }

    /** Writes the value held in {@code bytes[offset, offset + length)} at the index. */
    public final void write(int index, byte[] bytes, int offset, int length)
    {
        if (length == 0 && !keepsEmpty())
            writeNull(index);
        else
            writeValue(index, bytes, offset, length);
    }

    /** Writes the value of {@code length} bytes at {@code address} at the index. */
    public final void writeMemory(int index, long address, int length)
    {
        if (length == 0 && !keepsEmpty())
            writeNull(index);
        else
            writeValueFromMemory(index, address, length);
    }

    /** Reads a value of {@code length} bytes from {@code in} and writes it at the index. */
    public final void read(int index, DataInputPlus in, int length) throws IOException
    {
        if (length == 0 && !keepsEmpty())
            writeNull(index);
        else
            readValue(index, in, length);
    }

    /** Whether a zero-length value is a value (true) or null (false). */
    protected boolean keepsEmpty()
    {
        return false;
    }

    public void writeNull(int index)
    {
        vector.setNull(index);
    }

    /** Drops what was written at {@code index} and after it: the next write is at {@code index}. */
    public void rollback(int index)
    {
    }

    /** Writes a bigint (token, WRITETIME); only the 64-bit integer writers take one. */
    public void writeLong(int index, long value)
    {
        throw new UnsupportedOperationException(getClass().getSimpleName());
    }

    /** Writes an int (TTL); only the 32-bit integer writer takes one. */
    public void writeInt(int index, int value)
    {
        throw new UnsupportedOperationException(getClass().getSimpleName());
    }

    protected abstract void writeValue(int index, byte[] bytes, int offset, int length);

    protected void writeValueFromMemory(int index, long address, int length)
    {
        byte[] bytes = scratch(length);
        MemoryUtil.getBytes(address, bytes, 0, length);
        writeValue(index, bytes, 0, length);
    }

    protected void readValue(int index, DataInputPlus in, int length) throws IOException
    {
        byte[] bytes = scratch(length);
        in.readFully(bytes, 0, length);
        writeValue(index, bytes, 0, length);
    }

    /** A reused array of at least {@code length} bytes, for a value that is decoded from memory or a stream. */
    protected final byte[] scratch(int length)
    {
        if (scratch == null || scratch.length < length)
            scratch = new byte[Math.max(length, scratch == null ? 64 : scratch.length * 2)];
        return scratch;
    }

    /** The writer for a vector created from {@link ArrowTypeMapping#field} of the same type. */
    public static ArrowValueWriter create(AbstractType<?> cqlType, FieldVector vector)
    {
        AbstractType<?> type = cqlType.unwrap();
        if (type instanceof AsciiType || type instanceof UTF8Type)
            return new VariableWidth((VarCharVector) vector);
        if (type instanceof ByteType)
            return new Int8((TinyIntVector) vector);
        if (type instanceof ShortType)
            return new Int16((SmallIntVector) vector);
        if (type instanceof Int32Type)
            return new Int32((IntVector) vector);
        if (type instanceof LongType && vector instanceof TimeStampMicroVector)
            return new LongWriter((TimeStampMicroVector) vector);
        if (type instanceof LongType || type instanceof CounterColumnType)
            return new LongWriter((BigIntVector) vector);
        if (type instanceof IntegerType && vector instanceof DecimalVector)
            return new Decimal128((DecimalVector) vector);
        if (type instanceof IntegerType || type instanceof BytesType || type instanceof InetAddressType)
            return new VariableWidth((VarBinaryVector) vector);
        if (type instanceof FloatType)
            return new Float32((Float4Vector) vector);
        if (type instanceof DoubleType)
            return new Float64((Float8Vector) vector);
        if (type instanceof BooleanType)
            return new Bool((BitVector) vector);
        if (type instanceof UUIDType || type instanceof TimeUUIDType)
            return new Uuid((UuidVector) vector);
        if (type instanceof SimpleDateType)
            return new Date32((DateDayVector) vector);
        if (type instanceof TimeType)
            return new LongWriter((TimeNanoVector) vector);
        if (type instanceof TimestampType || type instanceof DateType)
            return new LongWriter((TimeStampMilliTZVector) vector);
        if (type instanceof DurationType)
            return new MonthDayNano((IntervalMonthDayNanoVector) vector);
        if (type instanceof DecimalType)
            return new Decimal((StructVector) vector);
        if (type instanceof MapType)
            return new MapWriter((MapType<?, ?>) type, (MapVector) vector);
        if (type instanceof ListType || type instanceof SetType)
            return new ListWriter((CollectionType<?>) type, (ListVector) vector);
        if (type instanceof TupleType)
            return new StructWriter((TupleType) type, (StructVector) vector);
        if (type instanceof VectorType)
            return new FixedSizeListWriter((VectorType<?>) type, (FixedSizeListVector) vector);
        throw new UnsupportedArrowTypeException("type " + type.asCQL3Type() + " has no Arrow mapping in contract v1");
    }

    /**
     * Arrow's own raw memory access (native order, little-endian on every platform Arrow runs on), the
     * same calls ArrowBuf makes after its bounds and reference count checks.
     */
    private static final class ArrowMemory
    {
        static byte getByte(long address)
        {
            return org.apache.arrow.memory.util.MemoryUtil.getByte(address);
        }

        static void putByte(long address, byte value)
        {
            org.apache.arrow.memory.util.MemoryUtil.putByte(address, value);
        }

        static void putShort(long address, short value)
        {
            org.apache.arrow.memory.util.MemoryUtil.putShort(address, value);
        }

        static int getInt(long address)
        {
            return org.apache.arrow.memory.util.MemoryUtil.getInt(address);
        }

        static void putInt(long address, int value)
        {
            org.apache.arrow.memory.util.MemoryUtil.putInt(address, value);
        }

        static void putLong(long address, long value)
        {
            org.apache.arrow.memory.util.MemoryUtil.putLong(address, value);
        }

        static void copyToMemory(byte[] bytes, int offset, long address, int length)
        {
            org.apache.arrow.memory.util.MemoryUtil.copyToMemory(bytes, offset, address, length);
        }
    }

    /** Sets the bit of the index in the validity buffer at {@code address}. */
    private static void setBit(long address, int index)
    {
        long at = address + (index >>> 3);
        ArrowMemory.putByte(at, (byte) (ArrowMemory.getByte(at) | (1 << (index & 7))));
    }

    private static void unsetBit(long address, int index)
    {
        long at = address + (index >>> 3);
        ArrowMemory.putByte(at, (byte) (ArrowMemory.getByte(at) & ~(1 << (index & 7))));
    }

    /**
     * text, ascii, blob, varint and inet: the bytes, copied once into the data buffer.  A value read
     * from an sstable is read straight into it.  The offsets, validity and data are written at their
     * addresses, which are read again whenever the vector's buffers change; the capacity is checked
     * once per value.
     */
    static final class VariableWidth extends ArrowValueWriter
    {
        private final BaseVariableWidthVector v;
        private ArrowBuf offsets;
        private ArrowBuf validity;
        private ArrowBuf data;
        private long offsetsAddress;
        private long validityAddress;
        private long dataAddress;
        private int capacity;
        private long dataCapacity;
        /** A view over the whole data buffer, made again only when the buffer grows. */
        private ArrowBuf viewOf;
        private ByteBuffer view;

        VariableWidth(BaseVariableWidthVector v)
        {
            super(v);
            this.v = v;
        }

        @Override
        protected boolean keepsEmpty()
        {
            return true;
        }

        private void refresh()
        {
            offsets = v.getOffsetBuffer();
            validity = v.getValidityBuffer();
            data = v.getDataBuffer();
            offsetsAddress = offsets.memoryAddress();
            validityAddress = validity.memoryAddress();
            dataAddress = data.memoryAddress();
            capacity = v.getValueCapacity();
            dataCapacity = data.capacity();
        }

        private boolean stale()
        {
            return v.getOffsetBuffer() != offsets || v.getValidityBuffer() != validity || v.getDataBuffer() != data;
        }

        /** The data offset the value at the index starts at, with room for it in the offsets and validity. */
        private int start(int index)
        {
            if (index >= capacity || stale())
            {
                while (index >= v.getValueCapacity())
                    v.reallocValidityAndOffsetBuffers();
                refresh();
            }
            int last = v.getLastSet();
            if (last < index - 1)
            {
                // indexes that were never written are nulls
                int end = ArrowMemory.getInt(offsetsAddress + (long) (last + 1) * BaseVariableWidthVector.OFFSET_WIDTH);
                for (int i = last + 1; i < index; i++)
                {
                    ArrowMemory.putInt(offsetsAddress + (long) (i + 1) * BaseVariableWidthVector.OFFSET_WIDTH, end);
                    unsetBit(validityAddress, i);
                }
            }
            return ArrowMemory.getInt(offsetsAddress + (long) index * BaseVariableWidthVector.OFFSET_WIDTH);
        }

        /** Makes room for data up to {@code end}; returns the data buffer's address. */
        private long data(long end)
        {
            if (end > dataCapacity || stale())
            {
                while (v.getDataBuffer().capacity() < end)
                    v.reallocDataBuffer();
                refresh();
            }
            return dataAddress;
        }

        private void end(int index, int end)
        {
            ArrowMemory.putInt(offsetsAddress + (long) (index + 1) * BaseVariableWidthVector.OFFSET_WIDTH, end);
            setBit(validityAddress, index);
            v.setLastSet(index);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            int start = start(index);
            long address = data(start + (long) length);
            ArrowMemory.copyToMemory(bytes, offset, address + start, length);
            end(index, start + length);
        }

        @Override
        protected void writeValueFromMemory(int index, long address, int length)
        {
            int start = start(index);
            MemoryUtil.setBytes(address, data(start + (long) length) + start, length);
            end(index, start + length);
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            if (!(in instanceof RebufferingInputStream))
            {
                super.readValue(index, in, length);
                return;
            }
            int start = start(index);
            data(start + (long) length);
            if (data != viewOf)
            {
                view = data.nioBuffer(0, (int) data.capacity());
                viewOf = data;
            }
            view.limit(start + length).position(start);
            ((RebufferingInputStream) in).readFully(view);
            end(index, start + length);
        }

        @Override
        public void writeNull(int index)
        {
            int start = start(index);
            ArrowMemory.putInt(offsetsAddress + (long) (index + 1) * BaseVariableWidthVector.OFFSET_WIDTH, start);
            unsetBit(validityAddress, index);
            v.setLastSet(index);
        }

        @Override
        public void rollback(int index)
        {
            if (v.getLastSet() >= index)
                v.setLastSet(index - 1);
        }
    }

    /**
     * A fixed-width vector written at its buffer addresses, which are read again whenever its buffers
     * change; the capacity is checked once per value.  Values are little-endian, as Arrow stores them.
     */
    private abstract static class FixedWidth extends ArrowValueWriter
    {
        private final BaseFixedWidthVector v;
        private final int width;
        private ArrowBuf validity;
        private ArrowBuf data;
        private long validityAddress;
        private long dataAddress;
        private int capacity;

        FixedWidth(BaseFixedWidthVector v, int width)
        {
            super(v);
            this.v = v;
            this.width = width;
        }

        private void ensure(int index)
        {
            if (index < capacity && v.getDataBuffer() == data && v.getValidityBuffer() == validity)
                return;
            while (index >= v.getValueCapacity())
                v.reAlloc();
            validity = v.getValidityBuffer();
            data = v.getDataBuffer();
            validityAddress = validity.memoryAddress();
            dataAddress = data.memoryAddress();
            capacity = v.getValueCapacity();
        }

        /** Marks the index as set and returns the address of its value. */
        protected final long slot(int index)
        {
            ensure(index);
            setBit(validityAddress, index);
            return dataAddress + (long) index * width;
        }

        @Override
        public final void writeNull(int index)
        {
            ensure(index);
            unsetBit(validityAddress, index);
        }
    }

    private static final class Int8 extends FixedWidth
    {
        Int8(TinyIntVector v)
        {
            super(v, TinyIntVector.TYPE_WIDTH);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            ArrowMemory.putByte(slot(index), bytes[offset]);
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            ArrowMemory.putByte(slot(index), in.readByte());
        }
    }

    private static final class Int16 extends FixedWidth
    {
        Int16(SmallIntVector v)
        {
            super(v, SmallIntVector.TYPE_WIDTH);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            ArrowMemory.putShort(slot(index), ByteArrayUtil.getShort(bytes, offset));
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            ArrowMemory.putShort(slot(index), in.readShort());
        }
    }

    /** int, and date with the Unix epoch moved from 2^31 to 0. */
    private static class Int32 extends FixedWidth
    {
        Int32(BaseFixedWidthVector v)
        {
            super(v, Integer.BYTES);
        }

        protected int convert(int value)
        {
            return value;
        }

        @Override
        protected final void writeValue(int index, byte[] bytes, int offset, int length)
        {
            writeInt(index, convert(ByteArrayUtil.getInt(bytes, offset)));
        }

        @Override
        protected final void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            writeInt(index, convert(in.readInt()));
        }

        @Override
        public final void writeInt(int index, int value)
        {
            ArrowMemory.putInt(slot(index), value);
        }
    }

    private static final class Date32 extends Int32
    {
        Date32(DateDayVector v)
        {
            super(v);
        }

        @Override
        protected int convert(int value)
        {
            // Cassandra stores the day as an unsigned int with the Unix epoch at 2^31.
            return value - Integer.MIN_VALUE;
        }
    }

    /** bigint, counter, token and the 64-bit time types: a big-endian long into a little-endian one. */
    private static class LongWriter extends FixedWidth
    {
        LongWriter(BaseFixedWidthVector v)
        {
            super(v, Long.BYTES);
        }

        @Override
        protected final void writeValue(int index, byte[] bytes, int offset, int length)
        {
            writeLong(index, ByteArrayUtil.getLong(bytes, offset));
        }

        @Override
        protected final void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            writeLong(index, in.readLong());
        }

        @Override
        public final void writeLong(int index, long value)
        {
            ArrowMemory.putLong(slot(index), value);
        }
    }

    private static final class Float32 extends FixedWidth
    {
        Float32(Float4Vector v)
        {
            super(v, Float4Vector.TYPE_WIDTH);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            // the IEEE bits as they are
            ArrowMemory.putInt(slot(index), ByteArrayUtil.getInt(bytes, offset));
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            ArrowMemory.putInt(slot(index), in.readInt());
        }
    }

    private static final class Float64 extends FixedWidth
    {
        Float64(Float8Vector v)
        {
            super(v, Float8Vector.TYPE_WIDTH);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            ArrowMemory.putLong(slot(index), ByteArrayUtil.getLong(bytes, offset));
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            ArrowMemory.putLong(slot(index), in.readLong());
        }
    }

    private static final class Bool extends ArrowValueWriter
    {
        private final BitVector v;

        Bool(BitVector v)
        {
            super(v);
            this.v = v;
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            v.setSafe(index, bytes[offset] != 0 ? 1 : 0);
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            v.setSafe(index, in.readByte() != 0 ? 1 : 0);
        }
    }

    /** uuid and timeuuid: the 16 bytes in their big-endian order, in the storage vector of the extension type. */
    private static final class Uuid extends FixedWidth
    {
        Uuid(UuidVector v)
        {
            super(v.getUnderlyingVector(), UuidVector.TYPE_WIDTH);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            ArrowMemory.copyToMemory(bytes, offset, slot(index), UuidVector.TYPE_WIDTH);
        }

        @Override
        protected void readValue(int index, DataInputPlus in, int length) throws IOException
        {
            // a long is stored little-endian: reverse it to keep the bytes in order
            long address = slot(index);
            ArrowMemory.putLong(address, Long.reverseBytes(in.readLong()));
            ArrowMemory.putLong(address + Long.BYTES, Long.reverseBytes(in.readLong()));
        }
    }

    /** Integer sums: a varint into Decimal128(38, 0). */
    private static final class Decimal128 extends ArrowValueWriter
    {
        private final DecimalVector v;

        Decimal128(DecimalVector v)
        {
            super(v);
            this.v = v;
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            v.setSafe(index, new BigDecimal(new BigInteger(bytes, offset, length)));
        }
    }

    /** duration: three signed vints (months, days, nanoseconds). */
    private static final class MonthDayNano extends ArrowValueWriter
    {
        private final IntervalMonthDayNanoVector v;

        MonthDayNano(IntervalMonthDayNanoVector v)
        {
            super(v);
            this.v = v;
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            int months = (int) VIntCoding.getVInt(bytes, ByteArrayAccessor.instance, offset);
            offset += VIntCoding.readLengthOfVInt(bytes, ByteArrayAccessor.instance, offset);
            int days = (int) VIntCoding.getVInt(bytes, ByteArrayAccessor.instance, offset);
            offset += VIntCoding.readLengthOfVInt(bytes, ByteArrayAccessor.instance, offset);
            long nanos = VIntCoding.getVInt(bytes, ByteArrayAccessor.instance, offset);
            v.setSafe(index, months, days, nanos);
        }
    }

    /** decimal as Struct{unscaled: Binary, scale: Int32}; Cassandra stores the scale first, then the unscaled bytes. */
    private static final class Decimal extends ArrowValueWriter
    {
        private final StructVector v;
        private final VariableWidth unscaled;
        private final IntVector scale;

        Decimal(StructVector v)
        {
            super(v);
            this.v = v;
            this.unscaled = new VariableWidth((VarBinaryVector) v.getChild(ArrowTypeMapping.DECIMAL_UNSCALED));
            this.scale = (IntVector) v.getChild(ArrowTypeMapping.DECIMAL_SCALE);
        }

        @Override
        public void writeNull(int index)
        {
            v.setNull(index);
            unscaled.writeNull(index);
            scale.setNull(index);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            v.setIndexDefined(index);
            scale.setSafe(index, ByteArrayUtil.getInt(bytes, offset));
            unscaled.writeValue(index, bytes, offset + 4, length - 4);
        }

        @Override
        public void rollback(int index)
        {
            unscaled.rollback(index);
        }
    }

    /**
     * list and set.  A frozen value is read in place; a non-frozen one is written one element at a
     * time with {@link #startValue}, {@link #elements} and {@link #endValue}.
     */
    static final class ListWriter extends ArrowValueWriter
    {
        private final ListVector v;
        private final ArrowValueWriter elements;

        ListWriter(CollectionType<?> type, ListVector v)
        {
            super(v);
            this.v = v;
            AbstractType<?> elementType = type instanceof ListType ? ((ListType<?>) type).getElementsType()
                                                                   : ((SetType<?>) type).getElementsType();
            this.elements = create(elementType, v.getDataVector());
        }

        /** Starts the value at the index; returns the index of its first element. */
        int startValue(int index)
        {
            return v.startNewValue(index);
        }

        ArrowValueWriter elements()
        {
            return elements;
        }

        void endValue(int index, int size)
        {
            v.endValue(index, size);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            // [int count] then [int length][bytes] per element, a negative length for null
            int size = ByteArrayUtil.getInt(bytes, offset);
            int position = offset + 4;
            int first = v.startNewValue(index);
            for (int i = 0; i < size; i++)
                position = writeElement(elements, first + i, bytes, position);
            v.endValue(index, size);
        }

        @Override
        public void rollback(int index)
        {
            if (v.getLastSet() < index)
                return;
            int first = v.getOffsetBuffer().getInt((long) index * ListVector.OFFSET_WIDTH);
            v.setLastSet(index - 1);
            elements.rollback(first);
        }
    }

    /** Writes one [int length][bytes] element at the index and returns the position after it. */
    private static int writeElement(ArrowValueWriter writer, int index, byte[] bytes, int position)
    {
        int length = ByteArrayUtil.getInt(bytes, position);
        position += 4;
        if (length < 0)
        {
            writer.writeNull(index);
            return position;
        }
        writer.write(index, bytes, position, length);
        return position + length;
    }

    /** map: a frozen value read in place, or a non-frozen one written one entry at a time. */
    static final class MapWriter extends ArrowValueWriter
    {
        private final MapVector v;
        private final StructVector entries;
        private final ArrowValueWriter keys;
        private final ArrowValueWriter values;

        MapWriter(MapType<?, ?> type, MapVector v)
        {
            super(v);
            this.v = v;
            this.entries = (StructVector) v.getDataVector();
            this.keys = create(type.getKeysType(), entries.getChild(MapVector.KEY_NAME));
            this.values = create(type.getValuesType(), entries.getChild(MapVector.VALUE_NAME));
        }

        /** Starts the value at the index; returns the index of its first entry. */
        int startValue(int index)
        {
            return v.startNewValue(index);
        }

        /** Defines the entry at the index; its key and value are written next. */
        void entry(int index)
        {
            entries.setIndexDefined(index);
        }

        ArrowValueWriter keys()
        {
            return keys;
        }

        ArrowValueWriter values()
        {
            return values;
        }

        void endValue(int index, int size)
        {
            v.endValue(index, size);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            // [int count] then [int length][key bytes][int length][value bytes] per entry, in key order
            int size = ByteArrayUtil.getInt(bytes, offset);
            int position = offset + 4;
            int first = v.startNewValue(index);
            for (int i = 0; i < size; i++)
            {
                entries.setIndexDefined(first + i);
                position = writeElement(keys, first + i, bytes, position);
                position = writeElement(values, first + i, bytes, position);
            }
            v.endValue(index, size);
        }

        @Override
        public void rollback(int index)
        {
            if (v.getLastSet() < index)
                return;
            int first = v.getOffsetBuffer().getInt((long) index * ListVector.OFFSET_WIDTH);
            v.setLastSet(index - 1);
            keys.rollback(first);
            values.rollback(first);
        }
    }

    /**
     * tuple and UDT: one child per field, by position; fields missing from the value are null.  A
     * non-frozen UDT is written one field at a time with {@link #startValue} and {@link #field}.
     */
    static final class StructWriter extends ArrowValueWriter
    {
        private final StructVector v;
        private final ArrowValueWriter[] fields;

        StructWriter(TupleType type, StructVector v)
        {
            super(v);
            this.v = v;
            this.fields = new ArrowValueWriter[type.size()];
            for (int i = 0; i < fields.length; i++)
                fields[i] = create(type.type(i), (FieldVector) v.getChildByOrdinal(i));
        }

        void startValue(int index)
        {
            v.setIndexDefined(index);
        }

        int size()
        {
            return fields.length;
        }

        ArrowValueWriter field(int position)
        {
            return fields[position];
        }

        @Override
        public void writeNull(int index)
        {
            v.setNull(index);
            for (ArrowValueWriter field : fields)
                field.writeNull(index);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            // [int length][bytes] per field, a negative length for null; trailing fields may be left out
            v.setIndexDefined(index);
            int position = offset;
            int end = offset + length;
            for (ArrowValueWriter field : fields)
            {
                if (position < end)
                    position = writeElement(field, index, bytes, position);
                else
                    field.writeNull(index);
            }
        }

        @Override
        public void rollback(int index)
        {
            for (ArrowValueWriter field : fields)
                field.rollback(index);
        }
    }

    /** vector: fixed-length elements back to back, or each variable-length one after its unsigned vint length. */
    private static final class FixedSizeListWriter extends ArrowValueWriter
    {
        private final FixedSizeListVector v;
        private final VectorType<?> type;
        private final int elementLength;
        private final ArrowValueWriter elements;

        FixedSizeListWriter(VectorType<?> type, FixedSizeListVector v)
        {
            super(v);
            this.v = v;
            this.type = type;
            this.elementLength = type.elementType.valueLengthIfFixed();
            this.elements = create(type.elementType, v.getDataVector());
        }

        @Override
        public void writeNull(int index)
        {
            v.setNull(index);
            int offset = index * type.dimension;
            for (int i = 0; i < type.dimension; i++)
                elements.writeNull(offset + i);
        }

        @Override
        protected void writeValue(int index, byte[] bytes, int offset, int length)
        {
            int first = v.startNewValue(index);
            int position = offset;
            for (int i = 0; i < type.dimension; i++)
            {
                int size = elementLength;
                if (size < 0)
                {
                    size = VIntCoding.getUnsignedVInt32(bytes, ByteArrayAccessor.instance, position);
                    position += VIntCoding.readLengthOfVInt(bytes, ByteArrayAccessor.instance, position);
                }
                elements.write(first + i, bytes, position, size);
                position += size;
            }
        }

        @Override
        public void rollback(int index)
        {
            elements.rollback(index * type.dimension);
        }
    }
}
