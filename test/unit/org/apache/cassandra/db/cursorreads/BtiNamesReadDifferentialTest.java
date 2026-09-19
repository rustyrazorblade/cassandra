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

package org.apache.cassandra.db.cursorreads;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.CursorReads;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertTrue;

/**
 * Re-runs the {@link NamesReadDifferentialTest} corpus under the BTI format, where the row-index
 * seek engages.  The differential comparison (records + ReadResponse bytes) is the same; only the
 * on-disk format the scenarios materialize from changes.
 */
public class BtiNamesReadDifferentialTest extends NamesReadDifferentialTest
{
    @Override
    protected String formatName()
    {
        return "bti";
    }

    /**
     * Proves the per-block seeking names read ({@code CursorReads.completeNamesSeeking}) actually
     * engages, not the single covering walk: a scattered read over a row-indexed partition seeks
     * once per block-group.  The old covering walk issues exactly one row-index seek regardless of
     * the name spread, so a delta of two or more can only come from the grouped-seek path.
     */
    @Test
    public void seekingPathIssuesOneSeekPerBlockGroup() throws Throwable
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v1 bigint, v2 text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        writeLargeIndexedPartition(cfs);

        long now = FBUtilities.nowInSeconds();
        SinglePartitionReadCommand command = namesCommand(cfs, 1L, now, 5L, 500L, 1500L, 2500L, 3500L, 5999L);

        DatabaseDescriptor.setCursorReadsEnabled(true);
        try
        {
            long seeksBefore = CursorReads.sstableLegRowIndexSeeks();
            Util.getAll(command);
            long seekDelta = CursorReads.sstableLegRowIndexSeeks() - seeksBefore;
            assertTrue("seeking names path did not engage (row-index seeks advanced by " + seekDelta +
                       "; the covering walk would advance by exactly one)", seekDelta >= 2);
        }
        finally
        {
            DatabaseDescriptor.setCursorReadsEnabled(false);
        }
    }
}
