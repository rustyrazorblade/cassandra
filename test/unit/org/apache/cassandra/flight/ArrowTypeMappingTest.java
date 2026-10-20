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

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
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
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.holders.NullableIntervalMonthDayNanoHolder;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.FieldIdentifier;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.DurationType;
import org.apache.cassandra.db.marshal.EmptyType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LexicalUUIDType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.flight.FlightSqlContract.CLUSTERING_ORDER;
import static org.apache.cassandra.flight.FlightSqlContract.COLUMN_KIND;
import static org.apache.cassandra.flight.FlightSqlContract.PARTIAL_STATE;
import static org.apache.cassandra.flight.FlightSqlContract.POSITION;
import static org.apache.cassandra.flight.FlightSqlContract.TYPE_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ArrowTypeMappingTest
{
    private final List<FieldVector> closeLater = new java.util.ArrayList<>();
    private BufferAllocator allocator;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Before
    public void setup()
    {
        allocator = new RootAllocator();
    }

    @After
    public void teardown()
    {
        closeLater.forEach(FieldVector::close);
        closeLater.clear();
        allocator.close();
    }

    @Test
    public void simpleTypesMapToTheContractTypes()
    {
        assertArrowType(AsciiType.instance, ArrowType.Utf8.INSTANCE);
        assertArrowType(UTF8Type.instance, ArrowType.Utf8.INSTANCE);
        assertArrowType(ByteType.instance, new ArrowType.Int(8, true));
        assertArrowType(ShortType.instance, new ArrowType.Int(16, true));
        assertArrowType(Int32Type.instance, new ArrowType.Int(32, true));
        assertArrowType(LongType.instance, new ArrowType.Int(64, true));
        assertArrowType(CounterColumnType.instance, new ArrowType.Int(64, true));
        assertArrowType(IntegerType.instance, ArrowType.Binary.INSTANCE);
        assertArrowType(FloatType.instance, new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        assertArrowType(DoubleType.instance, new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE));
        assertArrowType(BooleanType.instance, ArrowType.Bool.INSTANCE);
        assertArrowType(BytesType.instance, ArrowType.Binary.INSTANCE);
        assertArrowType(UUIDType.instance, UuidType.INSTANCE);
        assertArrowType(TimeUUIDType.instance, UuidType.INSTANCE);
        assertArrowType(InetAddressType.instance, ArrowType.Binary.INSTANCE);
        assertArrowType(SimpleDateType.instance, new ArrowType.Date(DateUnit.DAY));
        assertArrowType(TimeType.instance, new ArrowType.Time(TimeUnit.NANOSECOND, 64));
        assertArrowType(TimestampType.instance, new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC"));
        assertArrowType(DurationType.instance, new ArrowType.Interval(IntervalUnit.MONTH_DAY_NANO));
    }

    @Test
    public void complexTypesMapToTheContractTypes()
    {
        Field decimal = field(DecimalType.instance);
        assertThat(decimal.getType()).isEqualTo(ArrowType.Struct.INSTANCE);
        assertThat(decimal.getChildren()).extracting(Field::getName).containsExactly("unscaled", "scale");
        assertThat(decimal.getChildren()).extracting(Field::getType)
                                         .containsExactly(ArrowType.Binary.INSTANCE, new ArrowType.Int(32, true));

        Field list = field(ListType.getInstance(Int32Type.instance, true));
        assertThat(list.getType()).isEqualTo(ArrowType.List.INSTANCE);
        assertThat(list.getChildren().get(0).getType()).isEqualTo(new ArrowType.Int(32, true));
        assertThat(field(SetType.getInstance(UTF8Type.instance, false)).getType()).isEqualTo(ArrowType.List.INSTANCE);

        Field map = field(MapType.getInstance(UTF8Type.instance, Int32Type.instance, true));
        assertThat(map.getType()).isEqualTo(new ArrowType.Map(true));
        Field entries = map.getChildren().get(0);
        assertThat(entries.getChildren()).extracting(Field::getName).containsExactly("key", "value");

        Field tuple = field(new TupleType(List.of(Int32Type.instance, UTF8Type.instance)));
        assertThat(tuple.getType()).isEqualTo(ArrowType.Struct.INSTANCE);
        assertThat(tuple.getChildren()).extracting(Field::getName).containsExactly("0", "1");

        Field udt = field(udt());
        assertThat(udt.getType()).isEqualTo(ArrowType.Struct.INSTANCE);
        assertThat(udt.getChildren()).extracting(Field::getName).containsExactly("street", "zip");

        Field vector = field(VectorType.getInstance(FloatType.instance, 3));
        assertThat(vector.getType()).isEqualTo(new ArrowType.FixedSizeList(3));
        assertThat(vector.getChildren().get(0).getType()).isEqualTo(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
    }

    @Test
    public void typesWithoutAMappingAreRejected()
    {
        assertThatThrownBy(() -> field(EmptyType.instance)).isInstanceOf(UnsupportedArrowTypeException.class);
        assertThatThrownBy(() -> field(LexicalUUIDType.instance)).isInstanceOf(UnsupportedArrowTypeException.class);
    }

    @Test
    public void textValues()
    {
        VarCharVector v = write(UTF8Type.instance, json("\"héllo\""), ByteBufferUtil.EMPTY_BYTE_BUFFER, null);
        assertThat(v.getObject(0).toString()).isEqualTo("héllo");
        assertThat(v.getObject(1).toString()).isEmpty();
        assertThat(v.isNull(2)).isTrue();
        VarCharVector a = write(AsciiType.instance, json("\"abc\""));
        assertThat(a.getObject(0).toString()).isEqualTo("abc");
    }

    @Test
    public void writingDoesNotMoveTheValuePosition()
    {
        ByteBuffer text = UTF8Type.instance.decompose("same");
        VarCharVector v = write(UTF8Type.instance, text, text);
        assertThat(v.getObject(1).toString()).isEqualTo("same");
        assertThat(text.remaining()).isEqualTo(4);
        ByteBuffer uuid = UUIDType.instance.decompose(UUID.fromString("550e8400-e29b-41d4-a716-446655440000"));
        UuidVector u = write(UUIDType.instance, uuid, uuid);
        assertThat(u.getObject(1)).isEqualTo(u.getObject(0));
        assertThat(uuid.remaining()).isEqualTo(16);
        ByteBuffer direct = ByteBuffer.allocateDirect(3).put(new byte[]{ 1, 2, 3 }).flip();
        VarBinaryVector b = write(BytesType.instance, direct, direct);
        assertThat(b.get(1)).containsExactly(1, 2, 3);
    }

    @Test
    public void integerValues()
    {
        TinyIntVector i8 = write(ByteType.instance, json("-128"), json("127"));
        assertThat(i8.get(0)).isEqualTo((byte) -128);
        assertThat(i8.get(1)).isEqualTo((byte) 127);
        SmallIntVector i16 = write(ShortType.instance, json("-32768"), json("32767"));
        assertThat(i16.get(0)).isEqualTo((short) -32768);
        assertThat(i16.get(1)).isEqualTo((short) 32767);
        IntVector i32 = write(Int32Type.instance, json(Integer.toString(Integer.MIN_VALUE)), json(Integer.toString(Integer.MAX_VALUE)));
        assertThat(i32.get(0)).isEqualTo(Integer.MIN_VALUE);
        assertThat(i32.get(1)).isEqualTo(Integer.MAX_VALUE);
        BigIntVector i64 = write(LongType.instance, json(Long.toString(Long.MIN_VALUE)), json(Long.toString(Long.MAX_VALUE)));
        assertThat(i64.get(0)).isEqualTo(Long.MIN_VALUE);
        assertThat(i64.get(1)).isEqualTo(Long.MAX_VALUE);
        BigIntVector counter = write(CounterColumnType.instance, CounterColumnType.instance.decompose(42L));
        assertThat(counter.get(0)).isEqualTo(42L);
    }

    @Test
    public void varintIsTwosComplementBinary()
    {
        BigInteger big = new BigInteger("-123456789012345678901234567890");
        VarBinaryVector v = write(IntegerType.instance, IntegerType.instance.decompose(big), ByteBufferUtil.EMPTY_BYTE_BUFFER);
        assertThat(new BigInteger(v.get(0))).isEqualTo(big);
        assertThat(v.get(1)).isEmpty();
    }

    @Test
    public void decimalIsUnscaledAndScale()
    {
        java.math.BigDecimal d = new java.math.BigDecimal("-12345678901234567890.0123456789");
        StructVector v = write(DecimalType.instance, DecimalType.instance.decompose(d), ByteBufferUtil.EMPTY_BYTE_BUFFER, null);
        VarBinaryVector unscaled = (VarBinaryVector) v.getChild("unscaled");
        IntVector scale = (IntVector) v.getChild("scale");
        assertThat(new java.math.BigDecimal(new BigInteger(unscaled.get(0)), scale.get(0))).isEqualTo(d);
        assertThat(v.isNull(1)).isTrue();
        assertThat(v.isNull(2)).isTrue();
    }

    @Test
    public void floatingPointValues()
    {
        Float4Vector f = write(FloatType.instance, FloatType.instance.decompose(Float.NaN), FloatType.instance.decompose(-0.0f),
                               FloatType.instance.decompose(Float.MAX_VALUE));
        assertThat(f.get(0)).isNaN();
        assertThat(Float.floatToRawIntBits(f.get(1))).isEqualTo(Float.floatToRawIntBits(-0.0f));
        assertThat(f.get(2)).isEqualTo(Float.MAX_VALUE);
        Float8Vector d = write(DoubleType.instance, DoubleType.instance.decompose(Double.NEGATIVE_INFINITY),
                               DoubleType.instance.decompose(Double.MIN_VALUE));
        assertThat(d.get(0)).isEqualTo(Double.NEGATIVE_INFINITY);
        assertThat(d.get(1)).isEqualTo(Double.MIN_VALUE);
    }

    @Test
    public void booleanAndBlobValues()
    {
        BitVector b = write(BooleanType.instance, json("true"), json("false"));
        assertThat(b.get(0)).isEqualTo(1);
        assertThat(b.get(1)).isEqualTo(0);
        VarBinaryVector blob = write(BytesType.instance, json("\"0x00ff10\""), ByteBufferUtil.EMPTY_BYTE_BUFFER);
        assertThat(blob.get(0)).containsExactly(0x00, 0xff, 0x10);
        assertThat(blob.get(1)).isEmpty();
    }

    @Test
    public void uuidValuesKeepTheirBytes()
    {
        UUID random = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
        UUID time = UUID.fromString("e3e2d6a0-6dd1-11ee-b962-0242ac120002");
        UuidVector u = write(UUIDType.instance, UUIDType.instance.decompose(random), ByteBufferUtil.EMPTY_BYTE_BUFFER, null);
        assertThat(u.getObject(0)).isEqualTo(random);
        assertThat(u.isNull(1)).isTrue();
        assertThat(u.isNull(2)).isTrue();
        UuidVector t = write(TimeUUIDType.instance, UUIDType.instance.decompose(time));
        assertThat(t.getObject(0)).isEqualTo(time);
    }

    @Test
    public void inetIsFourOrSixteenBytes()
    {
        VarBinaryVector v = write(InetAddressType.instance, json("\"127.0.0.1\""), json("\"::1\""));
        assertThat(v.get(0)).hasSize(4).containsExactly(127, 0, 0, 1);
        assertThat(v.get(1)).hasSize(16);
    }

    @Test
    public void dateIsShiftedToTheUnixEpoch()
    {
        DateDayVector v = write(SimpleDateType.instance, json("\"1970-01-01\""), json("\"2024-02-29\""), json("\"1969-12-31\""),
                                SimpleDateType.instance.decompose(0), SimpleDateType.instance.decompose(-1));
        assertThat(v.get(0)).isZero();
        assertThat(v.get(1)).isEqualTo((int) java.time.LocalDate.of(2024, 2, 29).toEpochDay());
        assertThat(v.get(2)).isEqualTo(-1);
        assertThat(v.get(3)).isEqualTo(Integer.MIN_VALUE);
        assertThat(v.get(4)).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    public void timeAndTimestampValues()
    {
        TimeNanoVector t = write(TimeType.instance, json("\"23:59:59.999999999\""));
        assertThat(t.get(0)).isEqualTo(86_399_999_999_999L);
        TimeStampMilliTZVector ts = write(TimestampType.instance, TimestampType.instance.decompose(new java.util.Date(-1L)),
                                          TimestampType.instance.decompose(new java.util.Date(1_700_000_000_123L)));
        assertThat(ts.get(0)).isEqualTo(-1L);
        assertThat(ts.get(1)).isEqualTo(1_700_000_000_123L);
        assertThat(ts.getTimeZone()).isEqualTo("UTC");
    }

    @Test
    public void durationIsMonthDayNano()
    {
        IntervalMonthDayNanoVector v = write(DurationType.instance, json("\"-1mo2d3ns\""), json("\"14mo40d1h\""));
        NullableIntervalMonthDayNanoHolder h = new NullableIntervalMonthDayNanoHolder();
        v.get(0, h);
        assertThat(h.months).isEqualTo(-1);
        assertThat(h.days).isEqualTo(-2);
        assertThat(h.nanoseconds).isEqualTo(-3L);
        v.get(1, h);
        assertThat(h.months).isEqualTo(14);
        assertThat(h.days).isEqualTo(40);
        assertThat(h.nanoseconds).isEqualTo(3_600_000_000_000L);
    }

    @Test
    public void zeroLengthFixedWidthValuesAreNull()
    {
        for (AbstractType<?> type : List.of(ByteType.instance, ShortType.instance, Int32Type.instance, LongType.instance,
                                            FloatType.instance, DoubleType.instance, BooleanType.instance, UUIDType.instance,
                                            TimeUUIDType.instance, SimpleDateType.instance, TimeType.instance,
                                            TimestampType.instance, DurationType.instance, DecimalType.instance))
        {
            FieldVector v = write(type, ByteBufferUtil.EMPTY_BYTE_BUFFER, null);
            assertThat(v.isNull(0)).as(type.asCQL3Type().toString()).isTrue();
            assertThat(v.isNull(1)).as(type.asCQL3Type().toString()).isTrue();
        }
    }

    @Test
    public void listAndSetValues()
    {
        ListVector list = write(ListType.getInstance(Int32Type.instance, false), json("[3, 1, 2]"), json("[]"), null);
        assertThat(items(list.getObject(0))).containsExactly(3, 1, 2);
        assertThat(items(list.getObject(1))).isEmpty();
        assertThat(list.isNull(2)).isTrue();
        ListVector set = write(SetType.getInstance(UTF8Type.instance, false), json("[\"b\", \"a\"]"));
        assertThat(items(set.getObject(0))).extracting(Object::toString).containsExactly("a", "b");
    }

    @Test
    public void mapValuesHaveSortedKeys()
    {
        MapVector map = write(MapType.getInstance(Int32Type.instance, UTF8Type.instance, false), json("{\"3\": \"c\", \"1\": \"a\"}"), null);
        @SuppressWarnings("unchecked")
        List<java.util.Map<String, ?>> entries = (List<java.util.Map<String, ?>>) map.getObject(0);
        assertThat(entries).hasSize(2);
        assertThat(entries.get(0).get("key")).isEqualTo(1);
        assertThat(entries.get(0).get("value").toString()).isEqualTo("a");
        assertThat(entries.get(1).get("key")).isEqualTo(3);
        assertThat(map.isNull(1)).isTrue();
    }

    @Test
    public void nestedCollections()
    {
        AbstractType<?> type = MapType.getInstance(UTF8Type.instance, ListType.getInstance(Int32Type.instance, false), false);
        MapVector map = write(type, json("{\"a\": [1, 2], \"b\": []}"));
        @SuppressWarnings("unchecked")
        List<java.util.Map<String, ?>> entries = (List<java.util.Map<String, ?>>) map.getObject(0);
        assertThat(items(entries.get(0).get("value"))).containsExactly(1, 2);
        assertThat(items(entries.get(1).get("value"))).isEmpty();
    }

    @Test
    public void tupleFieldsByPositionAndMissingFieldsAreNull()
    {
        TupleType tuple = new TupleType(List.of(Int32Type.instance, UTF8Type.instance, Int32Type.instance));
        ByteBuffer full = tuple.pack(Int32Type.instance.decompose(1), UTF8Type.instance.decompose("x"), null);
        ByteBuffer shortValue = TupleType.pack(org.apache.cassandra.db.marshal.ByteBufferAccessor.instance, Int32Type.instance.decompose(7));
        StructVector v = write(tuple, full, shortValue, null);
        assertThat(((IntVector) v.getChild("0")).get(0)).isEqualTo(1);
        assertThat(v.getChild("1").getObject(0).toString()).isEqualTo("x");
        assertThat(v.getChild("2").isNull(0)).isTrue();
        assertThat(((IntVector) v.getChild("0")).get(1)).isEqualTo(7);
        assertThat(v.getChild("1").isNull(1)).isTrue();
        assertThat(v.isNull(2)).isTrue();
    }

    @Test
    public void udtFieldsByName()
    {
        StructVector v = write(udt(), json("{\"street\": \"Main\", \"zip\": 12345}"), json("{\"street\": \"Elm\"}"));
        assertThat(v.getChild("street").getObject(0).toString()).isEqualTo("Main");
        assertThat(((IntVector) v.getChild("zip")).get(0)).isEqualTo(12345);
        assertThat(v.getChild("zip").isNull(1)).isTrue();
    }

    @Test
    public void vectorIsFixedSizeList()
    {
        FixedSizeListVector v = write(VectorType.getInstance(FloatType.instance, 3), json("[1.5, -2.0, 3.25]"), null);
        assertThat(items(v.getObject(0))).containsExactly(1.5f, -2.0f, 3.25f);
        assertThat(v.isNull(1)).isTrue();
        FixedSizeListVector text = write(VectorType.getInstance(UTF8Type.instance, 2), json("[\"a\", \"bc\"]"));
        assertThat(items(text.getObject(0))).extracting(Object::toString).containsExactly("a", "bc");
    }

    @Test
    public void columnMetadataAndNullability()
    {
        TableMetadata single = TableMetadata.builder("ks", "single")
                                            .addPartitionKeyColumn("k", Int32Type.instance)
                                            .addClusteringColumn("c1", Int32Type.instance)
                                            .addClusteringColumn("c2", ReversedType.getInstance(UTF8Type.instance))
                                            .addStaticColumn("s", UTF8Type.instance)
                                            .addRegularColumn("v", MapType.getInstance(UTF8Type.instance, Int32Type.instance, true))
                                            .build();
        Field k = columnField(single, "k");
        assertThat(k.isNullable()).isFalse();
        assertThat(k.getMetadata()).containsEntry(COLUMN_KIND, "partition_key").containsEntry(POSITION, "0")
                                   .containsEntry(TYPE_NAME, "int").doesNotContainKey(CLUSTERING_ORDER);
        Field c1 = columnField(single, "c1");
        assertThat(c1.isNullable()).isTrue();
        assertThat(c1.getMetadata()).containsEntry(COLUMN_KIND, "clustering").containsEntry(POSITION, "0")
                                    .containsEntry(CLUSTERING_ORDER, "ASC");
        Field c2 = columnField(single, "c2");
        assertThat(c2.getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
        assertThat(c2.getMetadata()).containsEntry(POSITION, "1").containsEntry(CLUSTERING_ORDER, "DESC")
                                    .containsEntry(TYPE_NAME, "text");
        Field s = columnField(single, "s");
        assertThat(s.isNullable()).isTrue();
        assertThat(s.getMetadata()).containsEntry(COLUMN_KIND, "static").doesNotContainKey(POSITION);
        Field v = columnField(single, "v");
        assertThat(v.getMetadata()).containsEntry(COLUMN_KIND, "regular").containsEntry(TYPE_NAME, "map<text, int>");

        TableMetadata composite = TableMetadata.builder("ks", "composite")
                                               .addPartitionKeyColumn("a", Int32Type.instance)
                                               .addPartitionKeyColumn("b", UTF8Type.instance)
                                               .addRegularColumn("v", Int32Type.instance)
                                               .build();
        assertThat(columnField(composite, "a").isNullable()).isTrue();
        assertThat(columnField(composite, "b").getMetadata()).containsEntry(POSITION, "1");
    }

    @Test
    public void tokenWritetimeAndTtlFields()
    {
        Field token = ArrowTypeMapping.tokenField("token(k)");
        assertThat(token.getType()).isEqualTo(new ArrowType.Int(64, true));
        assertThat(token.isNullable()).isFalse();

        ColumnMetadata frozen = ColumnMetadata.regularColumn("ks", "t", "f", ListType.getInstance(Int32Type.instance, false), ColumnMetadata.NO_UNIQUE_ID);
        ColumnMetadata multiCell = ColumnMetadata.regularColumn("ks", "t", "m", ListType.getInstance(Int32Type.instance, true), ColumnMetadata.NO_UNIQUE_ID);
        Field wt = ArrowTypeMapping.writetimeField("writetime(f)", frozen);
        assertThat(wt.getType()).isEqualTo(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null));
        Field wtList = ArrowTypeMapping.writetimeField("writetime(m)", multiCell);
        assertThat(wtList.getType()).isEqualTo(ArrowType.List.INSTANCE);
        assertThat(wtList.getChildren().get(0).getType()).isEqualTo(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null));
        assertThat(ArrowTypeMapping.ttlField("ttl(f)", frozen).getType()).isEqualTo(new ArrowType.Int(32, true));
        Field ttlList = ArrowTypeMapping.ttlField("ttl(m)", multiCell);
        assertThat(ttlList.getChildren().get(0).getType()).isEqualTo(new ArrowType.Int(32, true));

        TimeStampMicroVector micros = (TimeStampMicroVector) wt.createVector(allocator);
        ArrowValueWriter.create(LongType.instance, micros).write(0, LongType.instance.decompose(1_700_000_000_000_001L));
        micros.setValueCount(1);
        assertThat(micros.get(0)).isEqualTo(1_700_000_000_000_001L);
        assertThat(micros.getObject(0)).isEqualTo(LocalDateTime.of(2023, 11, 14, 22, 13, 20, 1000));
        micros.close();

        ListVector listOfMicros = (ListVector) wtList.createVector(allocator);
        ByteBuffer value = ListType.getInstance(LongType.instance, false).decompose(Arrays.asList(5L, 6L));
        ArrowValueWriter.create(ListType.getInstance(LongType.instance, false), listOfMicros).write(0, value);
        listOfMicros.setValueCount(1);
        assertThat(((TimeStampMicroVector) listOfMicros.getDataVector()).get(1)).isEqualTo(6L);
        listOfMicros.close();
    }

    @Test
    public void partialStateFields()
    {
        Field count = ArrowTypeMapping.partialStateField("n", ArrowTypeMapping.PartialState.COUNT, null);
        assertThat(count.getType()).isEqualTo(new ArrowType.Int(64, true));
        assertThat(count.isNullable()).isFalse();
        assertThat(count.getMetadata()).containsEntry(PARTIAL_STATE, "count");

        for (AbstractType<?> integer : List.of(ByteType.instance, ShortType.instance, Int32Type.instance, LongType.instance, CounterColumnType.instance))
            assertThat(ArrowTypeMapping.partialStateField("s", ArrowTypeMapping.PartialState.SUM, integer).getType())
            .isEqualTo(new ArrowType.Decimal(38, 0, 128));
        assertThat(ArrowTypeMapping.partialStateField("s", ArrowTypeMapping.PartialState.SUM, DecimalType.instance).getType())
        .isEqualTo(ArrowType.Struct.INSTANCE);
        assertThat(ArrowTypeMapping.partialStateField("s", ArrowTypeMapping.PartialState.SUM, IntegerType.instance).getType())
        .isEqualTo(ArrowType.Binary.INSTANCE);
        assertThat(ArrowTypeMapping.partialStateField("s", ArrowTypeMapping.PartialState.SUM, FloatType.instance).getType())
        .isEqualTo(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE));

        Field avgSum = ArrowTypeMapping.partialStateField("a_sum", ArrowTypeMapping.PartialState.AVG_SUM, Int32Type.instance);
        assertThat(avgSum.getMetadata()).containsEntry(PARTIAL_STATE, "avg_sum");
        Field avgCount = ArrowTypeMapping.partialStateField("a_count", ArrowTypeMapping.PartialState.AVG_COUNT, Int32Type.instance);
        assertThat(avgCount.getType()).isEqualTo(new ArrowType.Int(64, true));
        assertThat(avgCount.getMetadata()).containsEntry(PARTIAL_STATE, "avg_count");

        Field min = ArrowTypeMapping.partialStateField("lo", ArrowTypeMapping.PartialState.MIN, TimeUUIDType.instance);
        assertThat(min.getType()).isEqualTo(UuidType.INSTANCE);
        assertThat(min.getMetadata()).containsEntry(PARTIAL_STATE, "min").containsEntry(TYPE_NAME, "timeuuid");
        assertThat(ArrowTypeMapping.partialStateField("hi", ArrowTypeMapping.PartialState.MAX, UTF8Type.instance).getMetadata())
        .containsEntry(PARTIAL_STATE, "max");

        assertThatThrownBy(() -> ArrowTypeMapping.partialStateField("s", ArrowTypeMapping.PartialState.SUM, UTF8Type.instance))
        .isInstanceOf(UnsupportedArrowTypeException.class);
    }

    @Test
    public void rowWriterWritesEveryColumn()
    {
        List<Field> fields = List.of(field(Int32Type.instance), ArrowTypeMapping.field("t", UTF8Type.instance, true, Collections.emptyMap()));
        try (org.apache.arrow.vector.VectorSchemaRoot root = org.apache.arrow.vector.VectorSchemaRoot.create(new org.apache.arrow.vector.types.pojo.Schema(fields), allocator))
        {
            ArrowRowWriter writer = new ArrowRowWriter(root, List.of(Int32Type.instance, UTF8Type.instance));
            writer.writeRow(Arrays.asList(Int32Type.instance.decompose(1), UTF8Type.instance.decompose("a")));
            writer.writeRow(Arrays.asList(null, null));
            writer.finish();
            assertThat(root.getRowCount()).isEqualTo(2);
            assertThat(((IntVector) root.getVector(0)).get(0)).isEqualTo(1);
            assertThat(root.getVector(1).isNull(1)).isTrue();
            writer.reset();
            writer.writeRow(Arrays.asList(Int32Type.instance.decompose(9), UTF8Type.instance.decompose("z")));
            writer.finish();
            assertThat(root.getRowCount()).isEqualTo(1);
            assertThat(((IntVector) root.getVector(0)).get(0)).isEqualTo(9);
        }
    }

    /**
     * A batch written after reset() reuses the vectors of the last one.  Its values must not take
     * anything from the old batch: a row that starts with nulls, shorter values and fewer elements.
     */
    @Test
    public void rowWriterReusesTheVectorsAfterReset()
    {
        List<AbstractType<?>> types = List.of(UTF8Type.instance, BytesType.instance, ListType.getInstance(UTF8Type.instance, false),
                                              MapType.getInstance(UTF8Type.instance, Int32Type.instance, false), DecimalType.instance,
                                              UUIDType.instance, udt().freeze(), Int32Type.instance);
        List<Field> fields = new java.util.ArrayList<>();
        for (int i = 0; i < types.size(); i++)
            fields.add(ArrowTypeMapping.field("c" + i, types.get(i), true, Collections.emptyMap()));
        List<ByteBuffer> full = Arrays.asList(UTF8Type.instance.decompose("a long text value"), ByteBufferUtil.bytes("blob value"),
                                              json("[\"x\", \"yy\", \"zzz\"]").bytes(types.get(2)),
                                              json("{\"k1\": 1, \"k2\": 2, \"k3\": 3}").bytes(types.get(3)),
                                              DecimalType.instance.decompose(new java.math.BigDecimal("12345.678")),
                                              UUIDType.instance.decompose(UUID.randomUUID()),
                                              json("{\"street\": \"main street\", \"zip\": 12345}").bytes(types.get(6)),
                                              Int32Type.instance.decompose(7));
        List<ByteBuffer> nulls = Arrays.asList(new ByteBuffer[types.size()]);
        List<ByteBuffer> small = Arrays.asList(UTF8Type.instance.decompose("b"), ByteBufferUtil.bytes("c"),
                                               json("[\"q\"]").bytes(types.get(2)), json("{\"k9\": 9}").bytes(types.get(3)),
                                               DecimalType.instance.decompose(java.math.BigDecimal.ONE),
                                               UUIDType.instance.decompose(UUID.randomUUID()),
                                               json("{\"street\": \"s\"}").bytes(types.get(6)), Int32Type.instance.decompose(8));
        try (org.apache.arrow.vector.VectorSchemaRoot root = org.apache.arrow.vector.VectorSchemaRoot.create(new org.apache.arrow.vector.types.pojo.Schema(fields), allocator))
        {
            root.allocateNew();
            ArrowRowWriter writer = new ArrowRowWriter(root, types);
            for (int i = 0; i < 5; i++)
                writer.writeRow(full);
            writer.finish();
            writer.reset();
            List<List<ByteBuffer>> second = List.of(nulls, small, nulls, full, nulls);
            for (List<ByteBuffer> row : second)
                writer.writeRow(row);
            writer.finish();
            assertThat(root.getRowCount()).isEqualTo(second.size());
            for (int r = 0; r < second.size(); r++)
                for (int c = 0; c < types.size(); c++)
                    assertThat(ArrowValueReader.read(root.getVector(c), r, types.get(c))).as("row %d column %d", r, c)
                                                                                          .isEqualTo(second.get(r).get(c));
            // a null carries no bytes, so the batch sends nothing of the old one
            for (int c : new int[]{ 0, 1 })
            {
                org.apache.arrow.vector.BaseVariableWidthVector v = (org.apache.arrow.vector.BaseVariableWidthVector) root.getVector(c);
                for (int r = 0; r < second.size(); r++)
                    if (second.get(r).get(c) == null)
                        assertThat(v.getOffsetBuffer().getInt(4L * (r + 1))).as("end of null row %d, column %d", r, c)
                                                                           .isEqualTo(v.getOffsetBuffer().getInt(4L * r));
            }
        }
    }

    /** One value of every mapped type, in its CQL serialized form, with empty values and null elements. */
    private List<Object[]> samples()
    {
        UserType udt = udt();
        TupleType tuple = new TupleType(List.of(Int32Type.instance, UTF8Type.instance));
        List<Object[]> samples = new java.util.ArrayList<>();
        Object[][] json = { { UTF8Type.instance, "\"a text value\"" }, { AsciiType.instance, "\"ascii\"" },
                            { IntegerType.instance, "123456789012345678901234567890" }, { InetAddressType.instance, "\"10.1.2.3\"" },
                            { ByteType.instance, "-7" }, { ShortType.instance, "-300" }, { Int32Type.instance, "-123456" },
                            { LongType.instance, "-1234567890123" }, { FloatType.instance, "1.5" }, { DoubleType.instance, "-2.25" },
                            { BooleanType.instance, "true" }, { UUIDType.instance, '"' + UUID.randomUUID().toString() + '"' },
                            { TimeUUIDType.instance, "\"" + org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID() + '"' },
                            { SimpleDateType.instance, "\"2024-02-29\"" }, { TimeType.instance, "\"12:34:56.789\"" },
                            { TimestampType.instance, "\"2024-02-29T12:34:56.789Z\"" }, { DurationType.instance, "\"1mo2d3ns\"" },
                            { DecimalType.instance, "-12345.6789" },
                            { ListType.getInstance(UTF8Type.instance, false), "[\"x\", \"\", \"zzz\"]" },
                            { SetType.getInstance(Int32Type.instance, false), "[3, 1, 2]" },
                            { MapType.getInstance(UTF8Type.instance, Int32Type.instance, false), "{\"k1\": 1, \"k2\": 2}" },
                            { tuple, "[5, \"five\"]" }, { udt.freeze(), "{\"street\": \"main\"}" },
                            { VectorType.getInstance(FloatType.instance, 3), "[1.0, 2.0, 3.0]" },
                            { VectorType.getInstance(UTF8Type.instance, 2), "[\"v\", \"ww\"]" } };
        for (Object[] sample : json)
        {
            AbstractType<?> type = (AbstractType<?>) sample[0];
            samples.add(new Object[]{ type, json((String) sample[1]).bytes(type), true });
        }
        // empty values: kept by text, blob, varint and inet, null for the others
        for (AbstractType<?> type : List.of(UTF8Type.instance, BytesType.instance, Int32Type.instance, DecimalType.instance,
                                            ListType.getInstance(Int32Type.instance, false)))
            samples.add(new Object[]{ type, ByteBufferUtil.EMPTY_BYTE_BUFFER, false });
        // a tuple with a null field, and a frozen list holding an empty element of a fixed-width type
        samples.add(new Object[]{ tuple, tuple.pack((ByteBuffer) null, UTF8Type.instance.decompose("t")), true });
        samples.add(new Object[]{ ListType.getInstance(Int32Type.instance, false),
                                  ListType.getInstance(Int32Type.instance, false).pack(List.of(Int32Type.instance.decompose(1), ByteBufferUtil.EMPTY_BYTE_BUFFER)), false });
        return samples;
    }

    /**
     * A value written from a heap buffer, a direct buffer, a byte array or a stream gives the same Arrow
     * value, between a value and a null written the same way.
     */
    @Test
    public void everySourceWritesTheSameValue() throws Exception
    {
        for (Object[] sample : samples())
        {
            AbstractType<?> type = (AbstractType<?>) sample[0];
            ByteBuffer value = (ByteBuffer) sample[1];
            FieldVector[] vectors = new FieldVector[4];
            for (int source = 0; source < vectors.length; source++)
            {
                FieldVector vector = vectors[source] = field(type).createVector(allocator);
                closeLater.add(vector);
                vector.allocateNew();
                ArrowValueWriter writer = ArrowValueWriter.create(type, vector);
                for (int index = 0; index < 4; index += 2)
                {
                    write(writer, source, index, value);
                    writer.write(index + 1, (ByteBuffer) null);
                }
                vector.setValueCount(4);
            }
            ByteBuffer expected = ArrowValueReader.read(vectors[0], 0, type);
            if ((Boolean) sample[2])
                assertThat(expected).as(type.asCQL3Type().toString()).isEqualTo(value);
            for (int source = 0; source < vectors.length; source++)
                for (int index = 0; index < 4; index++)
                    assertThat(ArrowValueReader.read(vectors[source], index, type)).as("%s, source %d, index %d", type.asCQL3Type(), source, index)
                                                                                   .isEqualTo(index % 2 == 0 ? expected : null);
        }
    }

    private static void write(ArrowValueWriter writer, int source, int index, ByteBuffer value) throws Exception
    {
        switch (source)
        {
            case 0:
                writer.write(index, value);
                break;
            case 1:
                ByteBuffer direct = ByteBuffer.allocateDirect(value.remaining());
                direct.put(value.duplicate()).flip();
                writer.write(index, direct);
                assertThat(direct.remaining()).isEqualTo(value.remaining());
                break;
            case 2:
                byte[] padded = new byte[value.remaining() + 3];
                value.duplicate().get(padded, 2, value.remaining());
                writer.write(index, padded, 2, value.remaining());
                break;
            default:
                writer.read(index, new org.apache.cassandra.io.util.DataInputBuffer(value, true), value.remaining());
        }
    }

    /** rollback(i) drops the values written at i and after: the values written next start at i again, with nothing of the old ones. */
    @Test
    public void rollbackDropsTheValuesFromTheIndex()
    {
        for (Object[] sample : samples())
        {
            AbstractType<?> type = (AbstractType<?>) sample[0];
            ByteBuffer value = (ByteBuffer) sample[1];
            if (!value.hasRemaining())
                continue;
            FieldVector vector = field(type).createVector(allocator);
            closeLater.add(vector);
            vector.allocateNew();
            ArrowValueWriter writer = ArrowValueWriter.create(type, vector);
            writer.write(0, value);
            writer.write(1, value);
            writer.write(2, value);
            writer.rollback(1);
            writer.writeNull(1);
            writer.write(2, value);
            writer.rollback(3);
            vector.setValueCount(3);
            assertThat(ArrowValueReader.read(vector, 0, type)).as(type.asCQL3Type().toString()).isEqualTo(ArrowValueReader.read(vector, 2, type));
            assertThat(ArrowValueReader.read(vector, 1, type)).as(type.asCQL3Type().toString()).isNull();
            if (vector instanceof org.apache.arrow.vector.BaseVariableWidthVector)
                assertThat(((org.apache.arrow.vector.BaseVariableWidthVector) vector).getOffsetBuffer().getInt(4L * 3))
                .as("bytes in %s", type.asCQL3Type()).isEqualTo(2 * value.remaining());
            if (vector instanceof ListVector)
                assertThat(((ListVector) vector).getOffsetBuffer().getInt(4L * 3))
                .as("elements in %s", type.asCQL3Type()).isEqualTo(2 * ((ListVector) vector).getObject(0).size());
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Object> items(Object list)
    {
        return (List<Object>) list;
    }

    private static UserType udt()
    {
        return new UserType("ks", ByteBufferUtil.bytes("address"),
                            List.of(FieldIdentifier.forUnquoted("street"), FieldIdentifier.forUnquoted("zip")),
                            List.of(UTF8Type.instance, Int32Type.instance), false);
    }

    private static Field field(AbstractType<?> type)
    {
        return ArrowTypeMapping.field("c", type, true, Collections.emptyMap());
    }

    private static Field columnField(TableMetadata table, String name)
    {
        return ArrowTypeMapping.columnField(table, table.getColumn(ColumnIdentifier.getInterned(name, true)), name);
    }

    private static void assertArrowType(AbstractType<?> type, ArrowType expected)
    {
        assertThat(field(type).getType()).as(type.asCQL3Type().toString()).isEqualTo(expected);
    }

    /** A value given as JSON, decoded with the column type by write(). */
    private static JsonValue json(String json)
    {
        return new JsonValue(json);
    }

    private static final class JsonValue
    {
        final String json;

        JsonValue(String json)
        {
            this.json = json;
        }

        ByteBuffer bytes(AbstractType<?> type)
        {
            return type.fromJSONObject(JsonUtils.decodeJson(json)).bindAndGet(QueryOptions.DEFAULT);
        }
    }

    @SuppressWarnings("unchecked")
    private <V extends FieldVector> V write(AbstractType<?> type, Object... values)
    {
        FieldVector vector = field(type).createVector(allocator);
        vector.allocateNew();
        ArrowValueWriter writer = ArrowValueWriter.create(type, vector);
        for (int i = 0; i < values.length; i++)
        {
            Object value = values[i];
            ByteBuffer bytes = value instanceof JsonValue ? ((JsonValue) value).bytes(type) : (ByteBuffer) value;
            writer.write(i, bytes);
        }
        vector.setValueCount(values.length);
        closeLater.add(vector);
        return (V) vector;
    }
}
