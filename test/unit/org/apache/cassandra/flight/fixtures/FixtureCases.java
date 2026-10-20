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

import java.util.List;

/**
 * The golden fixtures of contract v1.  Together they cover every type of section 9 of the integration
 * guide, nulls, zero-length values, statics, key metadata, WRITETIME, TTL and the partial aggregate states.
 */
public final class FixtureCases
{
    private FixtureCases()
    {
    }

    public static List<FixtureCase> all()
    {
        return List.of(
        new FixtureCase("text_types", "ascii, text and varchar map to Utf8",
                        "CREATE TABLE fixtures.text_types (k int PRIMARY KEY, a ascii, t text, vc varchar)")
        .columns("k", "a", "t", "vc")
        .row("{\"k\": 1, \"a\": \"abc\", \"t\": \"h\\u00e9llo \\u4e16\\u754c\", \"vc\": \"x\"}")
        .row("{\"k\": 2, \"a\": \"\", \"t\": \"\", \"vc\": \"\"}")
        .row("{\"k\": 3}"),

        new FixtureCase("integer_types", "tinyint, smallint, int and bigint map to Int8, Int16, Int32 and Int64",
                        "CREATE TABLE fixtures.integer_types (k int PRIMARY KEY, i8 tinyint, i16 smallint, i32 int, i64 bigint)")
        .columns("k", "i8", "i16", "i32", "i64")
        .row("{\"k\": 1, \"i8\": -128, \"i16\": -32768, \"i32\": -2147483648, \"i64\": -9223372036854775808}")
        .row("{\"k\": 2, \"i8\": 127, \"i16\": 32767, \"i32\": 2147483647, \"i64\": 9223372036854775807}")
        .row("{\"k\": 3, \"i8\": 0, \"i16\": 0, \"i32\": 0, \"i64\": 0}")
        .row("{\"k\": 4}"),

        new FixtureCase("counter", "counter maps to Int64",
                        "CREATE TABLE fixtures.counter (k int PRIMARY KEY, c counter)")
        .columns("k", "c")
        .counter()
        .row("{\"k\": 1, \"c\": 42}")
        .row("{\"k\": 2, \"c\": -7}"),

        new FixtureCase("varint_decimal", "varint maps to two's complement Binary, decimal to Struct{unscaled, scale}",
                        "CREATE TABLE fixtures.varint_decimal (k int PRIMARY KEY, vi varint, d decimal)")
        .columns("k", "vi", "d")
        .row("{\"k\": 1, \"vi\": 123456789012345678901234567890, \"d\": \"-12345678901234567890.0123456789\"}")
        .row("{\"k\": 2, \"vi\": -1, \"d\": \"1E+10\"}")
        .row("{\"k\": 3, \"vi\": 0, \"d\": \"0.000\"}")
        .row("{\"k\": 4}"),

        new FixtureCase("float_double", "float and double map to Float32 and Float64",
                        "CREATE TABLE fixtures.float_double (k int PRIMARY KEY, f float, d double)")
        .columns("k", "f", "d")
        .row("{\"k\": 1, \"f\": 1.5, \"d\": -2.25}")
        .row("{\"k\": 2, \"f\": \"NaN\", \"d\": \"Infinity\"}")
        .row("{\"k\": 3, \"f\": 3.4028235E38, \"d\": 4.9E-324}")
        .row("{\"k\": 4}"),

        new FixtureCase("boolean_blob", "boolean maps to Bool, blob to Binary",
                        "CREATE TABLE fixtures.boolean_blob (k int PRIMARY KEY, b boolean, bl blob)")
        .columns("k", "b", "bl")
        .row("{\"k\": 1, \"b\": true, \"bl\": \"0x00ff10\"}")
        .row("{\"k\": 2, \"b\": false, \"bl\": \"0x\"}")
        .row("{\"k\": 3}"),

        new FixtureCase("uuid_timeuuid", "uuid and timeuuid map to the arrow.uuid extension",
                        "CREATE TABLE fixtures.uuid_timeuuid (k int PRIMARY KEY, u uuid, tu timeuuid)")
        .columns("k", "u", "tu")
        .row("{\"k\": 1, \"u\": \"550e8400-e29b-41d4-a716-446655440000\", \"tu\": \"e3e2d6a0-6dd1-11ee-b962-0242ac120002\"}")
        .row("{\"k\": 2}"),

        new FixtureCase("inet", "inet maps to Binary of 4 or 16 bytes",
                        "CREATE TABLE fixtures.inet (k int PRIMARY KEY, ip inet)")
        .columns("k", "ip")
        .row("{\"k\": 1, \"ip\": \"127.0.0.1\"}")
        .row("{\"k\": 2, \"ip\": \"2001:db8::1\"}")
        .row("{\"k\": 3}"),

        new FixtureCase("date_time_timestamp", "date maps to Date32, time to Time64(ns), timestamp to Timestamp(ms, UTC)",
                        "CREATE TABLE fixtures.date_time_timestamp (k int PRIMARY KEY, d date, t time, ts timestamp)")
        .columns("k", "d", "t", "ts")
        .row("{\"k\": 1, \"d\": \"1970-01-01\", \"t\": \"00:00:00\", \"ts\": \"1970-01-01 00:00:00.000+0000\"}")
        .row("{\"k\": 2, \"d\": \"2024-02-29\", \"t\": \"23:59:59.999999999\", \"ts\": 1700000000123}")
        .row("{\"k\": 3, \"d\": \"1900-01-01\", \"t\": \"12:00:00.000000001\", \"ts\": \"1969-12-31 23:59:59.999+0000\"}")
        .row("{\"k\": 4}"),

        new FixtureCase("duration", "duration maps to Interval(MonthDayNano)",
                        "CREATE TABLE fixtures.duration (k int PRIMARY KEY, du duration)")
        .columns("k", "du")
        .row("{\"k\": 1, \"du\": \"1y2mo3d4h5m6s7ms8us9ns\"}")
        .row("{\"k\": 2, \"du\": \"-1mo2d3ns\"}")
        .row("{\"k\": 3}"),

        new FixtureCase("zero_length_values", "a zero-length value of a fixed-width type is null; text and blob keep it",
                        "CREATE TABLE fixtures.zero_length_values (k int PRIMARY KEY, i int, bi bigint, u uuid, ts timestamp, "
                        + "d decimal, t text, bl blob)")
        .columns("k", "i", "bi", "u", "ts", "d", "t", "bl")
        .row("{\"k\": 1, \"i\": \"\", \"bi\": \"\", \"u\": \"\", \"ts\": \"\", \"d\": \"\", "
             + "\"t\": \"\", \"bl\": \"0x\"}"),

        new FixtureCase("collections", "list and set map to List, map to Map with sorted keys; frozen and not frozen",
                        "CREATE TABLE fixtures.collections (k int PRIMARY KEY, l list<int>, s set<text>, m map<text, int>, "
                        + "fl frozen<list<int>>, fs frozen<set<text>>, fm frozen<map<int, text>>)")
        .columns("k", "l", "s", "m", "fl", "fs", "fm")
        .row("{\"k\": 1, \"l\": [3, 1, 2], \"s\": [\"b\", \"a\"], \"m\": {\"z\": 26, \"a\": 1}, "
             + "\"fl\": [1, 1], \"fs\": [\"x\"], \"fm\": {\"2\": \"two\", \"1\": \"one\"}}")
        .row("{\"k\": 2, \"fl\": [], \"fs\": [], \"fm\": {}}")
        .row("{\"k\": 3}"),

        new FixtureCase("nested_collections", "collections inside collections",
                        "CREATE TABLE fixtures.nested_collections (k int PRIMARY KEY, ml map<text, frozen<list<int>>>, "
                        + "ls list<frozen<set<int>>>)")
        .columns("k", "ml", "ls")
        .row("{\"k\": 1, \"ml\": {\"a\": [1, 2], \"b\": []}, \"ls\": [[2, 1], []]}")
        .row("{\"k\": 2}"),

        new FixtureCase("tuple_udt", "tuple maps to Struct by position, UDT to Struct by field name",
                        "CREATE TABLE fixtures.tuple_udt (k int PRIMARY KEY, tp frozen<tuple<int, text, double>>, addr frozen<address>, "
                        + "addrs map<text, frozen<address>>)")
        .type("CREATE TYPE fixtures.address (street text, zip int, tags frozen<set<text>>)")
        .columns("k", "tp", "addr", "addrs")
        .row("{\"k\": 1, \"tp\": [1, \"one\", 1.5], \"addr\": {\"street\": \"Main\", \"zip\": 12345, \"tags\": [\"home\"]}, "
             + "\"addrs\": {\"work\": {\"street\": \"Elm\", \"zip\": 1}}}")
        .row("{\"k\": 2, \"tp\": [2, null, null], \"addr\": {\"street\": \"Oak\"}}")
        .row("{\"k\": 3}"),

        new FixtureCase("vector", "vector<T, n> maps to FixedSizeList<T>(n)",
                        "CREATE TABLE fixtures.vector (k int PRIMARY KEY, fv vector<float, 3>, tv vector<text, 2>)")
        .columns("k", "fv", "tv")
        .row("{\"k\": 1, \"fv\": [1.5, -2.0, 3.25], \"tv\": [\"a\", \"bc\"]}")
        .row("{\"k\": 2}"),

        new FixtureCase("static_columns", "a static column is repeated on every row of its partition; "
                                          + "a partition with only static data gives one row with null clustering",
                        "CREATE TABLE fixtures.static_columns (k int, c int, s text static, v int, PRIMARY KEY (k, c))")
        .columns("k", "c", "s", "v")
        .row("{\"k\": 1, \"c\": 1, \"s\": \"shared\", \"v\": 10}")
        .row("{\"k\": 1, \"c\": 2, \"v\": 20}")
        .row("{\"k\": 2, \"s\": \"static only\"}"),

        new FixtureCase("key_metadata", "column kind, key position and clustering order metadata; composite partition key",
                        "CREATE TABLE fixtures.key_metadata (a int, b text, c1 int, c2 text, v int, PRIMARY KEY ((a, b), c1, c2)) "
                        + "WITH CLUSTERING ORDER BY (c1 ASC, c2 DESC)")
        .columns("a", "b", "c1", "c2", "v")
        .row("{\"a\": 1, \"b\": \"x\", \"c1\": 1, \"c2\": \"a\", \"v\": 1}")
        .row("{\"a\": 1, \"b\": \"x\", \"c1\": 1, \"c2\": \"b\", \"v\": 2}")
        .row("{\"a\": 1, \"b\": \"x\", \"c1\": 2, \"c2\": \"a\", \"v\": 3}")
        .row("{\"a\": 2, \"b\": \"y\", \"c1\": 1, \"c2\": \"a\", \"v\": 4}"),

        new FixtureCase("writetime_ttl", "token(...) is Int64; WRITETIME is Timestamp(us) and TTL is Int32, lists of them "
                                         + "for a non-frozen collection",
                        "CREATE TABLE fixtures.writetime_ttl (k int PRIMARY KEY, v int, l list<int>)")
        .token("\"k\"", "token_k")
        .columns("k", "v")
        .writetime("v")
        .ttl("v")
        .writetime("l")
        .ttl("l")
        .row("{\"k\": 1, \"v\": 1, \"l\": [1, 2]}", 1_700_000_000_000_001L, 86400)
        .row("{\"k\": 2, \"v\": 2}", 1_600_000_000_000_000L, 0)
        .row("{\"k\": 3}", 1_600_000_000_000_000L, 0),

        new FixtureCase("partial_group_by", "partial aggregates with GROUP BY: one row per group in each split",
                        "CREATE TABLE fixtures.partial_group_by (id int PRIMARY KEY, country text, amount int, price double)")
        .columns("country")
        .partial("count", null, "n")
        .partial("sum", "amount", "s")
        .partial("min", "amount", "lo")
        .partial("max", "amount", "hi")
        .partial("avg", "amount", "a")
        .partial("sum", "price", "ps")
        .groupBy("country")
        .row("{\"id\": 1, \"country\": \"US\", \"amount\": 2147483647, \"price\": 1.5}")
        .row("{\"id\": 2, \"country\": \"US\", \"amount\": 2147483647, \"price\": 2.5}")
        .row("{\"id\": 3, \"country\": \"FR\", \"amount\": -5, \"price\": 0.25}")
        .row("{\"id\": 4, \"country\": \"FR\"}"),

        new FixtureCase("partial_global", "partial aggregates with no GROUP BY: exactly one row per split",
                        "CREATE TABLE fixtures.partial_global (id int PRIMARY KEY, amount int)")
        .partial("count", null, "n")
        .partial("sum", "amount", "s")
        .partial("avg", "amount", "a")
        .row("{\"id\": 1, \"amount\": 10}")
        .row("{\"id\": 2, \"amount\": 20}"),

        new FixtureCase("partial_global_no_rows", "partial aggregates with no GROUP BY and no matching row: count 0, sum null",
                        "CREATE TABLE fixtures.partial_global_no_rows (id int PRIMARY KEY, amount int)")
        .partial("count", null, "n")
        .partial("sum", "amount", "s")
        .partial("min", "amount", "lo")
        );
    }
}
