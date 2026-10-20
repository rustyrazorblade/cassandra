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

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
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
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.LocalizeString;

import static org.apache.cassandra.flight.FlightSqlContract.CLUSTERING_ORDER;
import static org.apache.cassandra.flight.FlightSqlContract.COLUMN_KIND;
import static org.apache.cassandra.flight.FlightSqlContract.PARTIAL_STATE;
import static org.apache.cassandra.flight.FlightSqlContract.POSITION;
import static org.apache.cassandra.flight.FlightSqlContract.TYPE_NAME;

/**
 * The CQL to Arrow type mapping of contract v1.  The mapping is frozen: a change of any result here is a
 * new contract version.  The golden fixtures are generated from this class, and a test fails when they no
 * longer match.
 *
 * <p>A zero-length value is written as null when its Arrow type cannot hold an empty value; see
 * {@link ArrowValueWriter}.
 */
public final class ArrowTypeMapping
{
    /** Child field name of a list, as in the Arrow C++ and Rust libraries. */
    public static final String LIST_ITEM = "item";
    public static final String DECIMAL_UNSCALED = "unscaled";
    public static final String DECIMAL_SCALE = "scale";

    private ArrowTypeMapping()
    {
    }

    /** The field for one table column in a result. */
    public static Field columnField(TableMetadata table, ColumnMetadata column, String name)
    {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(TYPE_NAME, cqlTypeName(column.type));
        metadata.put(COLUMN_KIND, LocalizeString.toLowerCaseLocalized(column.kind.name()));
        if (column.isPrimaryKeyColumn())
            metadata.put(POSITION, Integer.toString(column.position()));
        if (column.isClusteringColumn())
            metadata.put(CLUSTERING_ORDER, column.clusteringOrder().name());

        boolean nullable = !(column.isPartitionKey() && table.partitionKeyColumns().size() == 1);
        return field(name, column.type, nullable, metadata);
    }

    /** The field for {@code token(<partition key>)}: the token as Int64, never null. */
    public static Field tokenField(String name)
    {
        return field(name, LongType.instance, false, Collections.singletonMap(TYPE_NAME, "bigint"));
    }

    /** {@code WRITETIME(col)}: Timestamp(us), a list of them for a non-frozen collection. */
    public static Field writetimeField(String name, ColumnMetadata column)
    {
        ArrowType micros = new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
        return perCellField(name, column, micros, "bigint");
    }

    /** {@code TTL(col)}: Int32, a list of them for a non-frozen collection. */
    public static Field ttlField(String name, ColumnMetadata column)
    {
        return perCellField(name, column, new ArrowType.Int(32, true), "int");
    }

    private static Field perCellField(String name, ColumnMetadata column, ArrowType cellType, String cqlType)
    {
        if (column.type.isMultiCell())
        {
            Field item = new Field(LIST_ITEM, FieldType.nullable(cellType), null);
            return new Field(name, new FieldType(true, ArrowType.List.INSTANCE, null,
                                                 Collections.singletonMap(TYPE_NAME, "list<" + cqlType + '>')),
                             Collections.singletonList(item));
        }
        return new Field(name, new FieldType(true, cellType, null, Collections.singletonMap(TYPE_NAME, cqlType)), null);
    }

    /** The partial state of one aggregate output; see {@link PartialState}. */
    public static Field partialStateField(String name, PartialState state, AbstractType<?> inputType)
    {
        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put(PARTIAL_STATE, state.contractName);
        switch (state)
        {
            case COUNT:
            case AVG_COUNT:
                metadata.put(TYPE_NAME, "bigint");
                return field(name, LongType.instance, false, metadata);
            case MIN:
            case MAX:
                metadata.put(TYPE_NAME, cqlTypeName(inputType));
                return field(name, inputType, true, metadata);
            case SUM:
            case AVG_SUM:
                return sumField(name, inputType, metadata);
            default:
                throw new AssertionError(state);
        }
    }

    private static Field sumField(String name, AbstractType<?> inputType, Map<String, String> metadata)
    {
        AbstractType<?> type = inputType.unwrap();
        if (type instanceof ByteType || type instanceof ShortType || type instanceof Int32Type
            || type instanceof LongType || type instanceof CounterColumnType)
        {
            metadata.put(TYPE_NAME, "decimal");
            return new Field(name, new FieldType(true, new ArrowType.Decimal(38, 0, 128), null, metadata), null);
        }
        if (type instanceof IntegerType || type instanceof DecimalType)
        {
            // Exact: varint sums stay varint and decimal sums stay decimal, so they never overflow.
            metadata.put(TYPE_NAME, cqlTypeName(type));
            return field(name, type, true, metadata);
        }
        if (type instanceof FloatType || type instanceof DoubleType)
        {
            metadata.put(TYPE_NAME, "double");
            return field(name, DoubleType.instance, true, metadata);
        }
        throw new UnsupportedArrowTypeException("sum is not supported on " + cqlTypeName(type));
    }

    /** Partial state of an aggregate output column, with its {@code cassandra.partial_state} value. */
    public enum PartialState
    {
        COUNT("count"), SUM("sum"), AVG_SUM("avg_sum"), AVG_COUNT("avg_count"), MIN("min"), MAX("max");

        public final String contractName;

        PartialState(String contractName)
        {
            this.contractName = contractName;
        }
    }

    public static String cqlTypeName(AbstractType<?> type)
    {
        return type.unwrap().asCQL3Type().toString();
    }

    /** The field of a CQL type, with the given nullability and metadata. */
    public static Field field(String name, AbstractType<?> cqlType, boolean nullable, Map<String, String> metadata)
    {
        AbstractType<?> type = cqlType.unwrap();
        FieldType fieldType;
        List<Field> children = null;
        ArrowType simple = simpleType(type);
        if (simple != null)
        {
            fieldType = new FieldType(nullable, simple, null, metadata);
        }
        else if (type instanceof DecimalType)
        {
            fieldType = new FieldType(nullable, ArrowType.Struct.INSTANCE, null, metadata);
            children = List.of(new Field(DECIMAL_UNSCALED, FieldType.notNullable(ArrowType.Binary.INSTANCE), null),
                               new Field(DECIMAL_SCALE, FieldType.notNullable(new ArrowType.Int(32, true)), null));
        }
        else if (type instanceof ListType || type instanceof SetType)
        {
            AbstractType<?> elements = type instanceof ListType ? ((ListType<?>) type).getElementsType()
                                                                : ((SetType<?>) type).getElementsType();
            fieldType = new FieldType(nullable, ArrowType.List.INSTANCE, null, metadata);
            children = List.of(field(LIST_ITEM, elements, false, null));
        }
        else if (type instanceof MapType)
        {
            MapType<?, ?> map = (MapType<?, ?>) type;
            fieldType = new FieldType(nullable, new ArrowType.Map(true), null, metadata);
            Field key = field(MapVector.KEY_NAME, map.getKeysType(), false, null);
            Field value = field(MapVector.VALUE_NAME, map.getValuesType(), false, null);
            children = List.of(new Field(MapVector.DATA_VECTOR_NAME, FieldType.notNullable(ArrowType.Struct.INSTANCE),
                                         List.of(key, value)));
        }
        else if (type instanceof UserType)
        {
            UserType udt = (UserType) type;
            fieldType = new FieldType(nullable, ArrowType.Struct.INSTANCE, null, metadata);
            children = new ArrayList<>(udt.size());
            for (int i = 0; i < udt.size(); i++)
                children.add(field(udt.fieldNameAsString(i), udt.fieldType(i), true, null));
        }
        else if (type instanceof TupleType)
        {
            TupleType tuple = (TupleType) type;
            fieldType = new FieldType(nullable, ArrowType.Struct.INSTANCE, null, metadata);
            children = new ArrayList<>(tuple.size());
            for (int i = 0; i < tuple.size(); i++)
                children.add(field(Integer.toString(i), tuple.type(i), true, null));
        }
        else if (type instanceof VectorType)
        {
            VectorType<?> vector = (VectorType<?>) type;
            fieldType = new FieldType(nullable, new ArrowType.FixedSizeList(vector.dimension), null, metadata);
            children = List.of(field(LIST_ITEM, vector.elementType, false, null));
        }
        else
        {
            throw new UnsupportedArrowTypeException("type " + type.asCQL3Type() + " has no Arrow mapping in contract v1");
        }
        return new Field(name, fieldType, children);
    }

    /** Arrow type of a CQL type that maps to one Arrow vector with no children, or null. */
    private static ArrowType simpleType(AbstractType<?> type)
    {
        if (type instanceof AsciiType || type instanceof UTF8Type)
            return ArrowType.Utf8.INSTANCE;
        if (type instanceof ByteType)
            return new ArrowType.Int(8, true);
        if (type instanceof ShortType)
            return new ArrowType.Int(16, true);
        if (type instanceof Int32Type)
            return new ArrowType.Int(32, true);
        if (type instanceof LongType || type instanceof CounterColumnType)
            return new ArrowType.Int(64, true);
        if (type instanceof IntegerType || type instanceof BytesType || type instanceof InetAddressType)
            return ArrowType.Binary.INSTANCE;
        if (type instanceof FloatType)
            return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
        if (type instanceof DoubleType)
            return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
        if (type instanceof BooleanType)
            return ArrowType.Bool.INSTANCE;
        if (type instanceof UUIDType || type instanceof TimeUUIDType)
            return UuidType.INSTANCE;
        if (type instanceof SimpleDateType)
            return new ArrowType.Date(DateUnit.DAY);
        if (type instanceof TimeType)
            return new ArrowType.Time(TimeUnit.NANOSECOND, 64);
        if (type instanceof TimestampType || type instanceof DateType)
            return new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC");
        if (type instanceof DurationType)
            return new ArrowType.Interval(IntervalUnit.MONTH_DAY_NANO);
        return null;
    }
}
