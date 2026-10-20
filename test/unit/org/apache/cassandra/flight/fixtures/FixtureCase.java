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

import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.flight.ArrowTypeMapping.PartialState;

/**
 * One golden fixture: the CQL table, the rows written to it, and the SELECT whose Arrow result the
 * fixture holds.
 */
public final class FixtureCase
{
    public static final String KEYSPACE = "fixtures";

    public enum OutputKind { COLUMN, TOKEN, WRITETIME, TTL, PARTIAL }

    /** One column of the result. */
    public static final class Output
    {
        public final OutputKind kind;
        public final String column;
        public final String name;
        public final PartialState state;
        /** The CQL text of the selector, for the SELECT statement. */
        public final String selector;

        Output(OutputKind kind, String column, String name, PartialState state, String selector)
        {
            this.kind = kind;
            this.column = column;
            this.name = name;
            this.state = state;
            this.selector = selector;
        }
    }

    /** One row written to the table, as a JSON object, with its write timestamp and TTL. */
    public static final class Row
    {
        public final String json;
        public final long timestamp;
        public final int ttl;

        Row(String json, long timestamp, int ttl)
        {
            this.json = json;
            this.timestamp = timestamp;
            this.ttl = ttl;
        }
    }

    public static final long DEFAULT_TIMESTAMP = 1_700_000_000_000_000L;

    public final String name;
    public final String description;
    public final List<String> types = new ArrayList<>();
    public final String table;
    public final List<Output> outputs = new ArrayList<>();
    public final List<Row> rows = new ArrayList<>();
    /** GROUP BY columns of a partial aggregate case, or none. */
    public final List<String> groupBy = new ArrayList<>();
    public boolean counter;

    FixtureCase(String name, String description, String table)
    {
        this.name = name;
        this.description = description;
        this.table = table;
    }

    FixtureCase type(String createType)
    {
        types.add(createType);
        return this;
    }

    FixtureCase columns(String... columns)
    {
        for (String c : columns)
            outputs.add(new Output(OutputKind.COLUMN, c, c, null, '"' + c + '"'));
        return this;
    }

    FixtureCase token(String partitionKey, String name)
    {
        outputs.add(new Output(OutputKind.TOKEN, partitionKey, name, null, "token(" + partitionKey + ") AS \"" + name + '"'));
        return this;
    }

    FixtureCase writetime(String column)
    {
        String name = "writetime_" + column;
        outputs.add(new Output(OutputKind.WRITETIME, column, name, null, "WRITETIME(\"" + column + "\") AS \"" + name + '"'));
        return this;
    }

    FixtureCase ttl(String column)
    {
        String name = "ttl_" + column;
        outputs.add(new Output(OutputKind.TTL, column, name, null, "TTL(\"" + column + "\") AS \"" + name + '"'));
        return this;
    }

    FixtureCase partial(String function, String column, String alias)
    {
        String call = function + '(' + (column == null ? "*" : '"' + column + '"') + ") AS \"" + alias + '"';
        switch (function)
        {
            case "count": outputs.add(new Output(OutputKind.PARTIAL, column, alias, PartialState.COUNT, call)); break;
            case "sum": outputs.add(new Output(OutputKind.PARTIAL, column, alias, PartialState.SUM, call)); break;
            case "min": outputs.add(new Output(OutputKind.PARTIAL, column, alias, PartialState.MIN, call)); break;
            case "max": outputs.add(new Output(OutputKind.PARTIAL, column, alias, PartialState.MAX, call)); break;
            case "avg":
                outputs.add(new Output(OutputKind.PARTIAL, column, alias + "_sum", PartialState.AVG_SUM, call));
                outputs.add(new Output(OutputKind.PARTIAL, column, alias + "_count", PartialState.AVG_COUNT, null));
                break;
            default: throw new IllegalArgumentException(function);
        }
        return this;
    }

    FixtureCase groupBy(String... columns)
    {
        groupBy.addAll(List.of(columns));
        return this;
    }

    FixtureCase row(String json)
    {
        return row(json, DEFAULT_TIMESTAMP, 0);
    }

    FixtureCase row(String json, long timestamp, int ttl)
    {
        rows.add(new Row(json, timestamp, ttl));
        return this;
    }

    FixtureCase counter()
    {
        counter = true;
        return this;
    }

    /** The SELECT of the fixture, in the form a client sends for one split. */
    public String select(String partitionKey)
    {
        StringBuilder sb = new StringBuilder("SELECT ");
        boolean first = true;
        for (Output o : outputs)
        {
            if (o.selector == null)
                continue;
            if (!first)
                sb.append(", ");
            sb.append(o.selector);
            first = false;
        }
        sb.append(" FROM \"").append(KEYSPACE).append("\".\"").append(name).append('"');
        sb.append(" WHERE token(").append(partitionKey).append(") > ? AND token(").append(partitionKey).append(") <= ?");
        if (!groupBy.isEmpty())
        {
            sb.append(" GROUP BY ");
            for (int i = 0; i < groupBy.size(); i++)
                sb.append(i == 0 ? "" : ", ").append('"').append(groupBy.get(i)).append('"');
        }
        return sb.toString();
    }
}
