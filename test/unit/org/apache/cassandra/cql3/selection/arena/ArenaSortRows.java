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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.utils.MonotonicClock;

/**
 * Test helper: buffers rows in an {@link ArenaRowBuffer}, sorts them with {@link ArenaSort}, and reads
 * the sorted rows back.  This is the same buffer, compare, and sort code a caller of the arena runs.
 */
final class ArenaSortRows
{
    private ArenaSortRows()
    {
    }

    /**
     * @param rows        rows of encoded column values; a null element is a null column
     * @param columnCount the number of columns per row
     * @param keyIndices  the sort key columns, most significant first
     * @param keyTypes    the type of each sort key column
     * @param keyReversed whether each sort key column sorts descending
     * @param limit       the number of leading rows to return, or {@code <= 0} for all rows
     * @param checkpoint  passed to {@link ArenaSort#sort}; may be null
     * @return the first {@code limit} rows in sorted order
     */
    static List<List<byte[]>> sort(List<List<byte[]>> rows,
                                   int columnCount,
                                   List<Integer> keyIndices,
                                   List<AbstractType<?>> keyTypes,
                                   List<Boolean> keyReversed,
                                   int limit,
                                   Runnable checkpoint)
    {
        long maxRows = Math.min(Integer.MAX_VALUE, DatabaseDescriptor.getCqlArenaAggregationMaxRows());
        long deadlineNanos = MonotonicClock.Global.preciseTime.now() + TimeUnit.MINUTES.toNanos(10);
        try (ArenaScratchPool.QueryScratch scratch = ArenaScratchPool.getInstance()
                                                                      .acquire(DatabaseDescriptor.getCqlArenaAggregationMaxQueryBytes(),
                                                                               deadlineNanos))
        {
            ArenaRowBuffer buffer = new ArenaRowBuffer(scratch.space(), scratch.spillHandler(), columnCount,
                                                       (int) maxRows, scratch.perQueryCapBytes());
            ArenaRowComparator comparator = new ArenaRowComparator(buffer, keyIndices, keyTypes, keyReversed);
            buffer.bindIndex(comparator);

            for (List<byte[]> row : rows)
            {
                boolean[] nullFlags = new boolean[columnCount];
                for (int i = 0; i < columnCount; i++)
                    nullFlags[i] = row.get(i) == null;
                buffer.appendRow(row, nullFlags, 0);
            }

            ArenaSort.sort(buffer, comparator, limit, checkpoint);

            int count = buffer.getRowCount();
            int returned = limit > 0 && limit < count ? limit : count;
            List<List<byte[]>> out = new ArrayList<>(returned);
            for (int i = 0; i < returned; i++)
                out.add(buffer.extractRow(i));
            return out;
        }
        catch (ArenaCapacityException e)
        {
            throw new RuntimeException(e);
        }
    }
}
