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
package org.apache.cassandra.cql3.selection.arena;

import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Branch coverage for {@link ArenaEncoding}, the single source of truth for which column types the arena
 * accepts.  These are pure predicate checks over {@link AbstractType}: no scratch pool, no singleton, no
 * global state, so every branch is exercised directly (TESTING.md, "Dealing with global state": prefer
 * the unit under test over a singleton).
 *
 * <p>Two independent gates:
 * <ul>
 *   <li>{@link ArenaEncoding#isEncodable} decides whether a value can be STORED as opaque payload.  It
 *       rejects the three structured kinds (collection, UDT, tuple) and accepts everything else.</li>
 *   <li>{@link ArenaEncoding#supportsByteComparableSortKey} decides whether a type can be a SORT KEY,
 *       i.e. has an order-preserving byte-comparable encoding.  A type that is byte-order comparable, or
 *       whose class overrides {@code asComparableBytes}, qualifies; a type that declines
 *       (e.g. {@link CounterColumnType}, which is CUSTOM-compared and does not override it) does not.
 *       {@code ReversedType} is unwrapped so the decision follows the base type.</li>
 * </ul>
 * The regression each catch: a change that lets an unstorable value (collection/UDT/tuple) into the arena
 * payload, or a change that lets a type with no byte-comparable encoding reach the arena sort (which
 * compares keys as raw bytes and would silently mis-order or throw), or a broken {@code ReversedType}
 * unwrap that would reject a legal DESC sort key.
 */
public class ArenaEncodingTest
{
    // --------------------------------------------------------------------------------------------
    // isEncodable: the three unstorable kinds are rejected; a plain scalar is accepted.
    // --------------------------------------------------------------------------------------------

    @Test
    public void plainScalarIsEncodable()
    {
        // A representative spread of plain scalars: all storable as opaque payload.
        assertTrue(ArenaEncoding.isEncodable(Int32Type.instance));
        assertTrue(ArenaEncoding.isEncodable(UTF8Type.instance));
        assertTrue(ArenaEncoding.isEncodable(UUIDType.instance));
        assertTrue(ArenaEncoding.isEncodable(DecimalType.instance));
        // A counter is a plain (non-structured) value, so it is storable even though it is not a sort key.
        assertTrue(ArenaEncoding.isEncodable(CounterColumnType.instance));
    }

    @Test
    public void collectionIsNotEncodable()
    {
        // multiCell list, multiCell set, and a frozen (non-multiCell) map: all are collections.
        assertFalse(ArenaEncoding.isEncodable(ListType.getInstance(Int32Type.instance, true)));
        assertFalse(ArenaEncoding.isEncodable(SetType.getInstance(UTF8Type.instance, true)));
        assertFalse(ArenaEncoding.isEncodable(MapType.getInstance(Int32Type.instance, UTF8Type.instance, false)));
    }

    @Test
    public void tupleIsNotEncodable()
    {
        AbstractType<?> tuple = new TupleType(Arrays.asList(Int32Type.instance, UTF8Type.instance));
        assertFalse(ArenaEncoding.isEncodable(tuple));
    }

    // --------------------------------------------------------------------------------------------
    // supportsByteComparableSortKey: byte-comparable types qualify; a declining type does not.
    // --------------------------------------------------------------------------------------------

    @Test
    public void byteComparableTypeIsASortKey()
    {
        // Int/text/uuid all have an order-preserving byte-comparable encoding.
        assertTrue(ArenaEncoding.supportsByteComparableSortKey(Int32Type.instance));
        assertTrue(ArenaEncoding.supportsByteComparableSortKey(UTF8Type.instance));
        assertTrue(ArenaEncoding.supportsByteComparableSortKey(UUIDType.instance));
        // Decimal is not byte-ORDER comparable, but its class overrides asComparableBytes, so it still
        // has a byte-comparable encoding and qualifies as a sort key.  This is the "overrides
        // asComparableBytes" branch, distinct from the "isByteOrderComparable" branch above.
        assertTrue(ArenaEncoding.supportsByteComparableSortKey(DecimalType.instance));
    }

    @Test
    public void typeWithoutByteComparableEncodingDeclinesSortKey()
    {
        // A counter is CUSTOM-compared and does not override asComparableBytes: it has no byte-comparable
        // encoding, so it can never be an arena sort key even though it is storable as payload.  This is
        // the branch that keeps the arena sort from ever meeting a key it cannot compare as bytes.
        assertFalse(ArenaEncoding.supportsByteComparableSortKey(CounterColumnType.instance));
    }

    @Test
    public void reversedTypeFollowsItsBaseType()
    {
        // ReversedType must be unwrapped: a DESC sort on a byte-comparable base is a legal sort key, and a
        // DESC sort on a declining base is not.  A missing unwrap would flip both answers.
        assertTrue(ArenaEncoding.supportsByteComparableSortKey(ReversedType.getInstance(Int32Type.instance)));
        assertFalse(ArenaEncoding.supportsByteComparableSortKey(ReversedType.getInstance(CounterColumnType.instance)));
    }
}
