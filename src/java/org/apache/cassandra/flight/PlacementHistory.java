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

import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;

import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.listeners.ChangeListener;
import org.apache.cassandra.tcm.ownership.DataPlacements;

/**
 * The data placements of the recent epochs on this node, so the {@code stale_replicas} check can compare
 * a split's replicas at the plan's epoch with its replicas now.  Placements are immutable and share their
 * unchanged parts, so keeping many epochs is cheap.  It starts recording the first time it is used.
 */
final class PlacementHistory implements ChangeListener
{
    static final int EPOCHS = 4096;

    private static volatile PlacementHistory instance;

    private final ConcurrentSkipListMap<Long, DataPlacements> placements = new ConcurrentSkipListMap<>();

    static PlacementHistory instance()
    {
        PlacementHistory history = instance;
        if (history == null)
        {
            synchronized (PlacementHistory.class)
            {
                history = instance;
                if (history == null)
                {
                    history = new PlacementHistory();
                    ClusterMetadataService.instance().log().addListener(history);
                    history.record(ClusterMetadata.current());
                    instance = history;
                }
            }
        }
        return history;
    }

    private void record(ClusterMetadata metadata)
    {
        placements.put(metadata.epoch.getEpoch(), metadata.placements());
        while (placements.size() > EPOCHS)
            placements.pollFirstEntry();
    }

    @Override
    public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
    {
        record(next);
    }

    /** The placements in effect at the epoch, or null when this node did not record that far back. */
    DataPlacements at(long epoch)
    {
        Map.Entry<Long, DataPlacements> entry = placements.floorEntry(epoch);
        return entry == null || placements.firstKey() > epoch ? null : entry.getValue();
    }
}
