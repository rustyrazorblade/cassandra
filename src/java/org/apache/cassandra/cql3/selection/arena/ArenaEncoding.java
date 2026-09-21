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

import java.lang.reflect.Method;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ValueAccessor;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Maps AbstractType to encoding information for off-heap storage.
 * Single source of truth for which column types are encodable in the arena.
 */
final class ArenaEncoding
{
    /**
     * Determine if a column type can be stored (as opaque payload) in the arena.
     * All standard CQL types except collections, UDTs, and tuples are storable.
     *
     * @param type the column type to check
     * @return true if the type can be stored in the arena
     */
    static boolean isEncodable(AbstractType<?> type)
    {
        // For research POC, accept all non-collection types.
        // Collections, UDTs, and tuples would need special handling.
        return !type.isCollection() && !type.isUDT() && !type.isTuple();
    }

    /**
     * Determine if a type can be a SORT KEY, i.e. produces an order-preserving {@link ByteComparable}
     * encoding whose unsigned byte comparison matches {@link AbstractType#compare}.  The arena sort
     * compares keys as bytes, never through {@link AbstractType#compare}, so a type with no
     * byte-comparable encoding cannot be a sort key.  When this returns false the whole ORDER BY
     * declines the arena path (see {@link ArenaOrdering#canEncode}); it never falls back to a typed
     * compare inside the arena sort.
     *
     * <p>A type supports byte-comparable encoding when it is byte-order comparable on its own, or when
     * its concrete class overrides {@code asComparableBytes}.  {@code ReversedType} is unwrapped so the
     * decision follows the base type.  The check runs at prepare time, not in a hot path.
     *
     * @param type the ordering column type to check
     * @return true if the type can be encoded and compared byte-comparably in the arena
     */
    static boolean supportsByteComparableSortKey(AbstractType<?> type)
    {
        AbstractType<?> base = type.unwrap(); // strip ReversedType; reversal is applied over the base encoding
        if (base.isByteOrderComparable)
            return true;

        try
        {
            Method m = base.getClass().getMethod("asComparableBytes",
                                                 ValueAccessor.class, Object.class, ByteComparable.Version.class);
            // A type that does not override the base method has no byte-comparable encoding and the
            // base implementation throws for it, so it cannot be a sort key.
            return m.getDeclaringClass() != AbstractType.class;
        }
        catch (NoSuchMethodException e)
        {
            return false;
        }
    }

    private ArenaEncoding()
    {
        // utility class
    }
}
