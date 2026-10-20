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
package org.apache.cassandra.flight.fixtures;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.flight.ArrowRowWriter;
import org.apache.cassandra.flight.ArrowTypeMapping;
import org.apache.cassandra.flight.ArrowTypeMapping.PartialState;
import org.apache.cassandra.flight.fixtures.FixtureCase.Output;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.schema.UserFunctions;
import org.apache.cassandra.utils.JsonUtils;

/**
 * Builds the golden fixtures from {@link FixtureCases} with the server's own mapping code, and writes
 * them as {@code <name>.cql} (the table, the rows and the query) and {@code <name>.arrow} (the expected
 * result as an Arrow IPC file).
 *
 * <p>To regenerate after a mapping change (which is a new contract version), run {@link #main} with the
 * test classpath and the fixture directory, {@code test/data/flight-fixtures/v1}.
 */
public final class Fixtures
{
    public static final String DIRECTORY = "test/data/flight-fixtures/v1";

    /** A fixture built in memory. */
    public static final class Built
    {
        public final FixtureCase source;
        public final TableMetadata table;
        public final Schema schema;
        public final List<AbstractType<?>> writerTypes;
        /** Result rows in token order, each a list of serialized values in schema order. */
        public final List<List<ByteBuffer>> rows;
        /** Token of the partition of each result row; Long.MIN_VALUE for an aggregate row. */
        public final List<Long> tokens;
        /** Serialized partition key of each result row; null for an aggregate row. */
        public final List<ByteBuffer> partitionKeys;
        public final String cql;

        Built(FixtureCase source, TableMetadata table, Schema schema, List<AbstractType<?>> writerTypes,
              List<List<ByteBuffer>> rows, List<Long> tokens, List<ByteBuffer> partitionKeys, String cql)
        {
            this.source = source;
            this.table = table;
            this.schema = schema;
            this.writerTypes = writerTypes;
            this.rows = rows;
            this.tokens = tokens;
            this.partitionKeys = partitionKeys;
            this.cql = cql;
        }

        public boolean isAggregate()
        {
            return source.outputs.stream().anyMatch(o -> o.kind == FixtureCase.OutputKind.PARTIAL);
        }

        /** Writes the given rows into a new root; the caller closes it. */
        public VectorSchemaRoot toRoot(BufferAllocator allocator, List<List<ByteBuffer>> selected)
        {
            VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
            root.allocateNew();
            ArrowRowWriter writer = new ArrowRowWriter(root, writerTypes);
            selected.forEach(writer::writeRow);
            return writer.finish();
        }

        public VectorSchemaRoot toRoot(BufferAllocator allocator)
        {
            return toRoot(allocator, rows);
        }
    }

    private Fixtures()
    {
    }

    public static List<Built> buildAll()
    {
        List<Built> built = new ArrayList<>();
        for (FixtureCase c : FixtureCases.all())
            built.add(build(c));
        return built;
    }

    public static Built build(FixtureCase c)
    {
        Types types = types(c);
        TableMetadata table = CreateTableStatement.parse(c.table, FixtureCase.KEYSPACE, null, types, UserFunctions.none())
                                                  .partitioner(Murmur3Partitioner.instance)
                                                  .build();

        List<Field> fields = new ArrayList<>();
        List<AbstractType<?>> writerTypes = new ArrayList<>();
        for (Output o : c.outputs)
        {
            ColumnMetadata column = o.column == null ? null : table.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned(o.column, true));
            switch (o.kind)
            {
                case COLUMN:
                    fields.add(ArrowTypeMapping.columnField(table, column, o.name));
                    writerTypes.add(column.type);
                    break;
                case TOKEN:
                    fields.add(ArrowTypeMapping.tokenField(o.name));
                    writerTypes.add(LongType.instance);
                    break;
                case WRITETIME:
                    fields.add(ArrowTypeMapping.writetimeField(o.name, column));
                    writerTypes.add(column.type.isMultiCell() ? ListType.getInstance(LongType.instance, false) : LongType.instance);
                    break;
                case TTL:
                    fields.add(ArrowTypeMapping.ttlField(o.name, column));
                    writerTypes.add(column.type.isMultiCell() ? ListType.getInstance(Int32Type.instance, false) : Int32Type.instance);
                    break;
                case PARTIAL:
                    fields.add(ArrowTypeMapping.partialStateField(o.name, o.state, column == null ? null : column.type));
                    writerTypes.add(partialWriterType(o.state, column == null ? null : column.type));
                    break;
            }
        }
        Schema schema = new Schema(fields);

        List<Map<ColumnMetadata, ByteBuffer>> base = new ArrayList<>();
        for (FixtureCase.Row row : c.rows)
            base.add(decode(table, row, c.counter));

        List<List<ByteBuffer>> rows = new ArrayList<>();
        List<Long> tokens = new ArrayList<>();
        List<ByteBuffer> keys = new ArrayList<>();
        boolean aggregate = c.outputs.stream().anyMatch(o -> o.kind == FixtureCase.OutputKind.PARTIAL);
        if (aggregate)
            aggregate(c, table, base, rows, tokens, keys);
        else
            scan(c, table, base, rows, tokens, keys);

        return new Built(c, table, schema, writerTypes, rows, tokens, keys, cql(c, table));
    }

    private static AbstractType<?> partialWriterType(PartialState state, AbstractType<?> input)
    {
        switch (state)
        {
            case COUNT:
            case AVG_COUNT:
                return LongType.instance;
            case MIN:
            case MAX:
                return input;
            default:
                AbstractType<?> t = input.unwrap();
                if (t instanceof FloatType || t instanceof DoubleType)
                    return DoubleType.instance;
                return IntegerType.instance;
        }
    }

    private static Types types(FixtureCase c)
    {
        if (c.types.isEmpty())
            return Types.none();
        Types.RawBuilder builder = Types.rawBuilder(FixtureCase.KEYSPACE);
        for (String createType : c.types)
        {
            // CREATE TYPE fixtures.name (field type, field type, ...)
            String head = createType.substring(0, createType.indexOf('(')).trim();
            String name = head.substring(head.lastIndexOf('.') + 1);
            String body = createType.substring(createType.indexOf('(') + 1, createType.lastIndexOf(')'));
            List<String> names = new ArrayList<>();
            List<String> fieldTypes = new ArrayList<>();
            for (String field : splitTopLevel(body))
            {
                String f = field.trim();
                int space = f.indexOf(' ');
                names.add(f.substring(0, space));
                fieldTypes.add(f.substring(space + 1).trim());
            }
            builder.add(name, names, fieldTypes);
        }
        return builder.build();
    }

    private static List<String> splitTopLevel(String s)
    {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < s.length(); i++)
        {
            char ch = s.charAt(i);
            if (ch == '<') depth++;
            else if (ch == '>') depth--;
            else if (ch == ',' && depth == 0)
            {
                parts.add(s.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(s.substring(start));
        return parts;
    }

    @SuppressWarnings("unchecked")
    private static Map<ColumnMetadata, ByteBuffer> decode(TableMetadata table, FixtureCase.Row row, boolean counter)
    {
        Map<String, Object> json = (Map<String, Object>) JsonUtils.decodeJson(row.json);
        Map<ColumnMetadata, ByteBuffer> values = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : json.entrySet())
        {
            ColumnMetadata column = table.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned(e.getKey(), true));
            if (column == null)
                throw new IllegalArgumentException("no column " + e.getKey() + " in " + table);
            ByteBuffer value = e.getValue() == null ? null
                             : column.type.isCounter() ? LongType.instance.decompose(((Number) e.getValue()).longValue())
                             : column.type.fromJSONObject(e.getValue()).bindAndGet(QueryOptions.DEFAULT);
            values.put(column, value);
        }
        return values;
    }

    private static ByteBuffer partitionKey(TableMetadata table, Map<ColumnMetadata, ByteBuffer> row)
    {
        List<ColumnMetadata> pk = table.partitionKeyColumns();
        if (pk.size() == 1)
            return row.get(pk.get(0));
        ByteBuffer[] parts = new ByteBuffer[pk.size()];
        for (int i = 0; i < parts.length; i++)
            parts[i] = row.get(pk.get(i));
        return CompositeType.build(ByteBufferAccessor.instance, parts);
    }

    private static long token(ByteBuffer key)
    {
        return Murmur3Partitioner.instance.getToken(key).getLongValue();
    }

    /** Rows in token order, then clustering order; static values repeated on every row of the partition. */
    private static void scan(FixtureCase c, TableMetadata table, List<Map<ColumnMetadata, ByteBuffer>> base,
                             List<List<ByteBuffer>> rows, List<Long> tokens, List<ByteBuffer> keys)
    {
        Map<ColumnMetadata, ByteBuffer> statics;
        // Group by partition: token, then key bytes.
        TreeMap<PartitionPosition, List<Integer>> partitions = new TreeMap<>();
        for (int i = 0; i < base.size(); i++)
        {
            ByteBuffer key = partitionKey(table, base.get(i));
            partitions.computeIfAbsent(new PartitionPosition(token(key), key), k -> new ArrayList<>()).add(i);
        }
        Comparator<Map<ColumnMetadata, ByteBuffer>> clusteringOrder = (a, b) -> {
            for (ColumnMetadata column : table.clusteringColumns())
            {
                ByteBuffer x = a.get(column), y = b.get(column);
                if (x == null || y == null)
                {
                    if (x != y)
                        return x == null ? -1 : 1;
                    continue;
                }
                int cmp = column.type.compare(x, y);
                if (cmp != 0)
                    return cmp;
            }
            return 0;
        };
        for (Map.Entry<PartitionPosition, List<Integer>> partition : partitions.entrySet())
        {
            statics = new LinkedHashMap<>();
            List<Integer> members = new ArrayList<>(partition.getValue());
            for (int i : members)
                for (ColumnMetadata s : table.staticColumns())
                    if (base.get(i).containsKey(s))
                        statics.put(s, base.get(i).get(s));
            members.sort((x, y) -> clusteringOrder.compare(base.get(x), base.get(y)));
            for (int i : members)
            {
                Map<ColumnMetadata, ByteBuffer> row = base.get(i);
                FixtureCase.Row source = c.rows.get(i);
                List<ByteBuffer> out = new ArrayList<>();
                for (Output o : c.outputs)
                {
                    ColumnMetadata column = o.column == null ? null : table.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned(o.column, true));
                    switch (o.kind)
                    {
                        case COLUMN:
                            out.add(column.isStatic() ? statics.get(column) : row.get(column));
                            break;
                        case TOKEN:
                            out.add(LongType.instance.decompose(partition.getKey().token));
                            break;
                        case WRITETIME:
                            out.add(perCell(column, row.get(column), LongType.instance.decompose(source.timestamp)));
                            break;
                        case TTL:
                            out.add(source.ttl == 0 ? null : perCell(column, row.get(column), Int32Type.instance.decompose(source.ttl)));
                            break;
                        default:
                            throw new AssertionError(o.kind);
                    }
                }
                rows.add(out);
                tokens.add(partition.getKey().token);
                keys.add(partition.getKey().key);
            }
        }
    }

    /** A cell value of WRITETIME or TTL, or a list of one per element for a non-frozen collection. */
    private static ByteBuffer perCell(ColumnMetadata column, ByteBuffer value, ByteBuffer cell)
    {
        if (value == null)
            return null;
        if (!column.type.isMultiCell())
            return cell;
        CollectionType<?> type = (CollectionType<?>) column.type;
        int size = type.unpack(value).size();
        if (type instanceof MapType)
            size /= 2;
        ByteBuffer[] cells = new ByteBuffer[size];
        Arrays.fill(cells, cell);
        AbstractType<?> elementType = cell.remaining() == 8 ? LongType.instance : Int32Type.instance;
        return ListType.getInstance(elementType, false).pack(Arrays.asList(cells));
    }

    /** Partial states over all rows, one row per group in group key order, or exactly one row without GROUP BY. */
    private static void aggregate(FixtureCase c, TableMetadata table, List<Map<ColumnMetadata, ByteBuffer>> base,
                                  List<List<ByteBuffer>> rows, List<Long> tokens, List<ByteBuffer> keys)
    {
        List<ColumnMetadata> groupColumns = new ArrayList<>();
        for (String g : c.groupBy)
            groupColumns.add(table.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned(g, true)));
        Comparator<List<ByteBuffer>> keyOrder = (a, b) -> {
            for (int i = 0; i < groupColumns.size(); i++)
            {
                int cmp = groupColumns.get(i).type.compare(a.get(i), b.get(i));
                if (cmp != 0)
                    return cmp;
            }
            return 0;
        };
        TreeMap<List<ByteBuffer>, List<Map<ColumnMetadata, ByteBuffer>>> groups = new TreeMap<>(keyOrder);
        if (groupColumns.isEmpty())
            groups.put(List.of(), new ArrayList<>(base));
        else
            for (Map<ColumnMetadata, ByteBuffer> row : base)
            {
                List<ByteBuffer> key = new ArrayList<>();
                for (ColumnMetadata g : groupColumns)
                    key.add(row.get(g));
                groups.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }

        for (Map.Entry<List<ByteBuffer>, List<Map<ColumnMetadata, ByteBuffer>>> group : groups.entrySet())
        {
            List<ByteBuffer> out = new ArrayList<>();
            for (Output o : c.outputs)
            {
                ColumnMetadata column = o.column == null ? null : table.getColumn(org.apache.cassandra.cql3.ColumnIdentifier.getInterned(o.column, true));
                if (o.kind == FixtureCase.OutputKind.COLUMN)
                {
                    out.add(group.getKey().get(groupColumns.indexOf(column)));
                    continue;
                }
                List<ByteBuffer> inputs = new ArrayList<>();
                for (Map<ColumnMetadata, ByteBuffer> row : group.getValue())
                    if (column == null || row.get(column) != null)
                        inputs.add(column == null ? null : row.get(column));
                out.add(partial(o.state, column, inputs));
            }
            rows.add(out);
            tokens.add(Long.MIN_VALUE);
            keys.add(null);
        }
    }

    private static ByteBuffer partial(PartialState state, ColumnMetadata column, List<ByteBuffer> inputs)
    {
        switch (state)
        {
            case COUNT:
            case AVG_COUNT:
                return LongType.instance.decompose((long) inputs.size());
            case MIN:
            case MAX:
            {
                ByteBuffer best = null;
                for (ByteBuffer v : inputs)
                    if (best == null || (state == PartialState.MIN ? column.type.compare(v, best) < 0 : column.type.compare(v, best) > 0))
                        best = v;
                return best;
            }
            default:
            {
                if (inputs.isEmpty())
                    return null;
                AbstractType<?> t = column.type.unwrap();
                if (t instanceof DoubleType || t instanceof FloatType)
                {
                    double sum = 0;
                    for (ByteBuffer v : inputs)
                        sum += ((Number) t.compose(v)).doubleValue();
                    return DoubleType.instance.decompose(sum);
                }
                BigInteger sum = BigInteger.ZERO;
                for (ByteBuffer v : inputs)
                    sum = sum.add(BigInteger.valueOf(((Number) t.compose(v)).longValue()));
                return IntegerType.instance.decompose(sum);
            }
        }
    }

    private static final String LICENSE = "-- Licensed to the Apache Software Foundation (ASF) under one\n"
                                          + "-- or more contributor license agreements.  See the NOTICE file\n"
                                          + "-- distributed with this work for additional information\n"
                                          + "-- regarding copyright ownership.  The ASF licenses this file\n"
                                          + "-- to you under the Apache License, Version 2.0 (the\n"
                                          + "-- \"License\"); you may not use this file except in compliance\n"
                                          + "-- with the License.  You may obtain a copy of the License at\n"
                                          + "--\n"
                                          + "--     http://www.apache.org/licenses/LICENSE-2.0\n"
                                          + "--\n"
                                          + "-- Unless required by applicable law or agreed to in writing, software\n"
                                          + "-- distributed under the License is distributed on an \"AS IS\" BASIS,\n"
                                          + "-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n"
                                          + "-- See the License for the specific language governing permissions and\n"
                                          + "-- limitations under the License.\n\n";

    private static String cql(FixtureCase c, TableMetadata table)
    {
        StringBuilder sb = new StringBuilder(LICENSE);
        sb.append("-- ").append(c.description).append('\n');
        sb.append("-- Expected result: ").append(c.name).append(".arrow (Arrow IPC file, contract v1)\n");
        for (String t : c.types)
            sb.append(t).append(";\n");
        sb.append(c.table).append(";\n");
        for (FixtureCase.Row row : c.rows)
        {
            if (c.counter)
            {
                @SuppressWarnings("unchecked")
                Map<String, Object> json = (Map<String, Object>) JsonUtils.decodeJson(row.json);
                Object k = json.get("k");
                for (Map.Entry<String, Object> e : json.entrySet())
                    if (!e.getKey().equals("k"))
                        sb.append("UPDATE fixtures.").append(c.name).append(" SET ").append(e.getKey()).append(" = ")
                          .append(e.getKey()).append(" + ").append(e.getValue()).append(" WHERE k = ").append(k).append(";\n");
                continue;
            }
            sb.append("INSERT INTO fixtures.").append(c.name).append(" JSON '").append(row.json.replace("'", "''"))
              .append("' DEFAULT UNSET USING TIMESTAMP ").append(row.timestamp);
            if (row.ttl > 0)
                sb.append(" AND TTL ").append(row.ttl);
            sb.append(";\n");
        }
        sb.append("-- The query of one split, with range_start and range_end bound to the split's token bounds:\n");
        sb.append(c.select(partitionKeyText(table))).append(";\n");
        return sb.toString();
    }

    private static String partitionKeyText(TableMetadata table)
    {
        StringBuilder sb = new StringBuilder();
        for (ColumnMetadata column : table.partitionKeyColumns())
            sb.append(sb.length() == 0 ? "" : ", ").append('"').append(column.name).append('"');
        return sb.toString();
    }

    /** Writes the .cql and .arrow file of every fixture into the directory. */
    public static void writeAll(Path directory, BufferAllocator allocator) throws IOException
    {
        Files.createDirectories(directory);
        for (Built built : buildAll())
        {
            Files.write(directory.resolve(built.source.name + ".cql"), built.cql.getBytes(StandardCharsets.UTF_8));
            try (VectorSchemaRoot root = built.toRoot(allocator);
                 OutputStream out = Files.newOutputStream(directory.resolve(built.source.name + ".arrow"));
                 ArrowFileWriter writer = new ArrowFileWriter(root, null, Channels.newChannel(out)))
            {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
        }
    }

    public static void main(String[] args) throws IOException
    {
        DatabaseDescriptor.clientInitialization();
        Path directory = Path.of(args.length > 0 ? args[0] : DIRECTORY);
        try (BufferAllocator allocator = new org.apache.arrow.memory.RootAllocator())
        {
            writeAll(directory, allocator);
        }
        System.out.println("Wrote " + FixtureCases.all().size() + " fixtures to " + directory.toAbsolutePath());
    }

    private static final class PartitionPosition implements Comparable<PartitionPosition>
    {
        final long token;
        final ByteBuffer key;

        PartitionPosition(long token, ByteBuffer key)
        {
            this.token = token;
            this.key = key;
        }

        @Override
        public int compareTo(PartitionPosition o)
        {
            int cmp = Long.compare(token, o.token);
            return cmp != 0 ? cmp : key.compareTo(o.key);
        }
    }
}
