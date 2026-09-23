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

package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/**
 * Random collection-target generator for the cursor 2i SQLite query differential (CASSANDRA-21706),
 * step 7.  This is the axis-1 collection family: a legacy index on a non-frozen collection column, by
 * map keys, map values, map entries, set values, or list values.
 *
 * <p>A collection is multi-valued, so it does not fit the scalar switch of {@link Cursor2iSchemaGenerator}
 * (one indexed value per row).  It lives in its own generator.  The oracle models a collection with a
 * child table, one row per element, so a {@code CONTAINS} read maps to a membership test:</p>
 * <ul>
 *   <li>map keys: index {@code keys(m)}, read {@code m CONTAINS KEY k}, oracle {@code WHERE k = ?}.</li>
 *   <li>map values: index {@code values(m)}, read {@code m CONTAINS v}, oracle {@code WHERE v = ?}.</li>
 *   <li>map entries: index {@code entries(m)}, read {@code m[k] = v}, oracle {@code WHERE k = ? AND v = ?}.</li>
 *   <li>set values: index {@code (s)}, read {@code s CONTAINS v}, oracle {@code WHERE v = ?}.</li>
 *   <li>list values: index {@code (l)}, read {@code l CONTAINS v}, oracle {@code WHERE v = ?}.</li>
 * </ul>
 *
 * <p>The collection elements are plain ints, so the oracle stores the same ints and compares them
 * directly; the value-class token of the scalar path is not needed here.  Every row's identity is its
 * partition key {@code id}, an int, so the compared projection is type-free.  A {@code CONTAINS} read has
 * no row order, so the compare sorts both id sets.</p>
 */
public final class Cursor2iCollectionGenerator
{
    /** Axis 1's collection family: where the legacy index sits on the collection. */
    public enum CollectionTarget
    {
        MAP_KEYS,
        MAP_VALUES,
        MAP_ENTRIES,
        SET_VALUES,
        LIST_VALUES
    }

    /** The map key domain: keys 0..KEY_CLASSES-1.  A bounded domain, so many rows share a key. */
    static final int KEY_CLASSES = 3;
    /** The element value domain: values 0..VALUE_CLASSES-1.  Bounded, so a CONTAINS read returns a set. */
    static final int VALUE_CLASSES = 4;
    /** The Cassandra literal for value class v is VALUE_BASE + v; the oracle stores the class index v. */
    static final int VALUE_BASE = 10;
    /** The Cassandra literal for key class k is KEY_BASE + k; the oracle stores the class index k. */
    static final int KEY_BASE = 100;
    /** The most elements a single collection holds. */
    private static final int MAX_ELEMENTS = 4;

    private Cursor2iCollectionGenerator()
    {
    }

    /** One read, expressed for both engines. */
    public static final class QueryCase
    {
        public final String label;
        public final String cassandraCql;
        public final String sqliteCql;

        QueryCase(String label, String cassandraCql, String sqliteCql)
        {
            this.label = label;
            this.cassandraCql = cassandraCql;
            this.sqliteCql = sqliteCql;
        }
    }

    /** Everything the harness loads and reads for one collection schema, on both engines. */
    public static final class GeneratedCollection
    {
        public final CollectionTarget target;
        public final String table;
        public final String qualifiedTable;
        public final String index;
        public final String collectionColumn;
        public final String cqlType;

        public final String createTableCql;
        public final String createIndexCql;
        public final List<String> cassandraInserts;

        public final String createChildTableSqlite;
        public final String insertChildSqlite;
        public final List<Object[]> childRows;

        public final List<QueryCase> queries;

        GeneratedCollection(CollectionTarget target, String table, String qualifiedTable, String index,
                            String collectionColumn, String cqlType, String createTableCql,
                            String createIndexCql, List<String> cassandraInserts,
                            String createChildTableSqlite, String insertChildSqlite, List<Object[]> childRows,
                            List<QueryCase> queries)
        {
            this.target = target;
            this.table = table;
            this.qualifiedTable = qualifiedTable;
            this.index = index;
            this.collectionColumn = collectionColumn;
            this.cqlType = cqlType;
            this.createTableCql = createTableCql;
            this.createIndexCql = createIndexCql;
            this.cassandraInserts = cassandraInserts;
            this.createChildTableSqlite = createChildTableSqlite;
            this.insertChildSqlite = insertChildSqlite;
            this.childRows = childRows;
            this.queries = queries;
        }

        public String describe()
        {
            return target + " / " + cqlType;
        }
    }

    /** Generates one schema per collection target, in a stable order: the full axis-1 collection family. */
    public static List<GeneratedCollection> generateProduct(String keyspace, int targetRows, long seed)
    {
        List<GeneratedCollection> out = new ArrayList<>();
        int n = 0;
        for (CollectionTarget target : CollectionTarget.values())
            out.add(generate(keyspace, n, target, targetRows, seed + n++));
        return out;
    }

    /** Builds the schema, the random load, and the reads for one collection target. */
    public static GeneratedCollection generate(String keyspace, int n, CollectionTarget target,
                                               int targetRows, long seed)
    {
        Random rnd = new Random(seed);
        String table = "coll_" + n;
        String qualified = keyspace + '.' + table;
        String index = "collidx_" + n;
        boolean map = target == CollectionTarget.MAP_KEYS
                      || target == CollectionTarget.MAP_VALUES
                      || target == CollectionTarget.MAP_ENTRIES;
        boolean list = target == CollectionTarget.LIST_VALUES;
        String column = "coll";
        String cqlType = map ? "map<int, int>" : (list ? "list<int>" : "set<int>");

        String createTableCql = "CREATE TABLE " + qualified + " (id int PRIMARY KEY, " + column + ' ' + cqlType + ')';
        String createIndexCql = "CREATE INDEX " + index + " ON " + qualified
                                + " (" + indexTarget(target, column) + ") USING 'legacy_local_table'";

        List<String> inserts = new ArrayList<>();
        // The child table holds one row per collection element; a map row also carries the key.
        String createChildTableSqlite = map
                                        ? "CREATE TABLE " + table + " (id INTEGER, k INTEGER, v INTEGER)"
                                        : "CREATE TABLE " + table + " (id INTEGER, v INTEGER)";
        String insertChildSqlite = map
                                   ? "INSERT INTO " + table + " (id, k, v) VALUES (?, ?, ?)"
                                   : "INSERT INTO " + table + " (id, v) VALUES (?, ?)";
        List<Object[]> childRows = new ArrayList<>();

        for (int id = 0; id < targetRows; id++)
        {
            if (map)
            {
                Map<Integer, Integer> m = randomMap(rnd);
                inserts.add("INSERT INTO " + qualified + " (id, " + column + ") VALUES (" + id + ", " + mapLiteral(m) + ')');
                for (Map.Entry<Integer, Integer> e : m.entrySet())
                    childRows.add(new Object[]{ id, e.getKey(), e.getValue() });
            }
            else if (list)
            {
                List<Integer> l = randomList(rnd);
                inserts.add("INSERT INTO " + qualified + " (id, " + column + ") VALUES (" + id + ", " + listLiteral(l) + ')');
                for (int v : l)
                    childRows.add(new Object[]{ id, v });
            }
            else
            {
                Set<Integer> s = randomSet(rnd);
                inserts.add("INSERT INTO " + qualified + " (id, " + column + ") VALUES (" + id + ", " + setLiteral(s) + ')');
                for (int v : s)
                    childRows.add(new Object[]{ id, v });
            }
        }

        List<QueryCase> queries = buildQueries(target, qualified, table, column);

        return new GeneratedCollection(target, table, qualified, index, column, cqlType, createTableCql,
                                       createIndexCql, inserts, createChildTableSqlite, insertChildSqlite,
                                       childRows, queries);
    }

    /** The index target expression for a collection: keys/values/entries for a map, the bare column else. */
    static String indexTarget(CollectionTarget target, String column)
    {
        switch (target)
        {
            case MAP_KEYS:    return "keys(" + column + ')';
            case MAP_VALUES:  return "values(" + column + ')';
            case MAP_ENTRIES: return "entries(" + column + ')';
            case SET_VALUES:
            case LIST_VALUES: return column;
            default:          throw new AssertionError("unhandled target " + target);
        }
    }

    private static List<QueryCase> buildQueries(CollectionTarget target, String qualified, String table, String column)
    {
        List<QueryCase> queries = new ArrayList<>();
        switch (target)
        {
            case MAP_KEYS:
                // One CONTAINS KEY read per key class.
                for (int k = 0; k < KEY_CLASSES; k++)
                    queries.add(new QueryCase("map-keys",
                                              "SELECT id FROM " + qualified + " WHERE " + column + " CONTAINS KEY " + (KEY_BASE + k),
                                              "SELECT DISTINCT id FROM " + table + " WHERE k = " + k));
                break;
            case MAP_VALUES:
            case SET_VALUES:
            case LIST_VALUES:
                // One CONTAINS read per value class.
                for (int v = 0; v < VALUE_CLASSES; v++)
                    queries.add(new QueryCase("contains-value",
                                              "SELECT id FROM " + qualified + " WHERE " + column + " CONTAINS " + (VALUE_BASE + v),
                                              "SELECT DISTINCT id FROM " + table + " WHERE v = " + v));
                break;
            case MAP_ENTRIES:
                // One entry read per (key class, value class) pair.
                for (int k = 0; k < KEY_CLASSES; k++)
                    for (int v = 0; v < VALUE_CLASSES; v++)
                        queries.add(new QueryCase("map-entry",
                                                  "SELECT id FROM " + qualified + " WHERE " + column + '[' + (KEY_BASE + k) + "] = " + (VALUE_BASE + v),
                                                  "SELECT id FROM " + table + " WHERE k = " + k + " AND v = " + v));
                break;
            default:
                throw new AssertionError("unhandled target " + target);
        }
        return queries;
    }

    private static Map<Integer, Integer> randomMap(Random rnd)
    {
        Map<Integer, Integer> m = new LinkedHashMap<>();
        int count = 1 + rnd.nextInt(Math.min(MAX_ELEMENTS, KEY_CLASSES));
        while (m.size() < count)
            m.put(rnd.nextInt(KEY_CLASSES), rnd.nextInt(VALUE_CLASSES));
        return m;
    }

    private static Set<Integer> randomSet(Random rnd)
    {
        Set<Integer> s = new LinkedHashSet<>();
        int count = 1 + rnd.nextInt(Math.min(MAX_ELEMENTS, VALUE_CLASSES));
        while (s.size() < count)
            s.add(rnd.nextInt(VALUE_CLASSES));
        return s;
    }

    private static List<Integer> randomList(Random rnd)
    {
        List<Integer> l = new ArrayList<>();
        int count = 1 + rnd.nextInt(MAX_ELEMENTS);
        for (int i = 0; i < count; i++)
            l.add(rnd.nextInt(VALUE_CLASSES));
        return l;
    }

    private static String mapLiteral(Map<Integer, Integer> m)
    {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<Integer, Integer> e : m.entrySet())
        {
            if (!first)
                sb.append(", ");
            sb.append(KEY_BASE + e.getKey()).append(": ").append(VALUE_BASE + e.getValue());
            first = false;
        }
        return sb.append('}').toString();
    }

    private static String setLiteral(Set<Integer> s)
    {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (int v : s)
        {
            if (!first)
                sb.append(", ");
            sb.append(VALUE_BASE + v);
            first = false;
        }
        return sb.append('}').toString();
    }

    private static String listLiteral(List<Integer> l)
    {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < l.size(); i++)
        {
            if (i > 0)
                sb.append(", ");
            sb.append(VALUE_BASE + l.get(i));
        }
        return sb.append(']').toString();
    }
}
