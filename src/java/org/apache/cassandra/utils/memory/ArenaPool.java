/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.utils.memory;

import org.apache.cassandra.config.DatabaseDescriptor;

/**
 * A {@link MemtablePool} that owns the one node-global {@link ArenaSegmentPool} and hands each memtable an
 * {@link ArenaAllocator} that draws regions from it.
 *
 * <p><b>One arena, allocated whole, up front.</b>  The pool builds a single {@link ArenaSegmentPool} on
 * construction, sized to the node off-heap budget.  That constructor allocates the whole budget as one
 * {@code MemorySegment} at once, so the node reserves and commits its memtable memory on startup.  The pool
 * carves that one block into regions that it assigns to memtables and reclaims for reuse across flush cycles,
 * the G1 region model.  There is one arena per node; an arena per table or per memtable would free and re-fault
 * memory on every flush, which is strictly wrong.
 *
 * <p><b>Sizing (the panel guardrails).</b>  Two bounds must hold so a write never fails or overflows a region:
 * <ul>
 *   <li>The pool capacity is the node off-heap budget.  The pool's clean threshold flushes a memtable long
 *       before the budget fills, so a spent budget does not front-run the pool limit; if it ever does, the
 *       allocator falls back to a direct malloc for that one value.</li>
 *   <li>The region ceiling is at least {@code max_mutation_size}, so one cloned value always fits one region
 *       contiguously.  A single value is bounded by {@code max_mutation_size}, so this makes
 *       {@link ArenaSegmentPool#acquire(int)}'s outsize rejection unreachable in normal operation.</li>
 * </ul>
 */
public class ArenaPool extends MemtablePool
{
    private final ArenaSegmentPool segmentPool;

    public ArenaPool(long maxOnHeapMemory, long maxOffHeapMemory, float cleanThreshold, MemtableCleaner cleaner)
    {
        super(maxOnHeapMemory, maxOffHeapMemory, cleanThreshold, cleaner);

        long baseSize = ArenaSegmentPool.DEFAULT_BASE_SIZE;

        // The region ceiling must hold one whole cloned value.  A single value is bounded by max_mutation_size,
        // so size the ceiling to at least that (rounded up to a base-size multiple), never below the default.
        long neededForMutation = roundUpToMultiple(DatabaseDescriptor.getMaxMutationSize(), baseSize);
        long maxSegmentSize = Math.max(ArenaSegmentPool.DEFAULT_MAX_SEGMENT_SIZE, neededForMutation);

        // Capacity is the node off-heap budget, allocated and committed whole on startup; keep it a positive
        // base-size multiple.
        long capacity = roundUpToMultiple(Math.max(maxOffHeapMemory, baseSize), baseSize);

        this.segmentPool = new ArenaSegmentPool(capacity, baseSize, maxSegmentSize,
                                                ArenaSegmentPool.DEFAULT_SEGMENT_UNITS, ArenaSegmentPool.DEFAULT_ALIGNMENT);
    }

    @Override
    public ArenaAllocator newAllocator(String table)
    {
        return new ArenaAllocator(this);
    }

    ArenaSegmentPool segmentPool()
    {
        return segmentPool;
    }

    private static long roundUpToMultiple(long value, long multiple)
    {
        return ((value + multiple - 1) / multiple) * multiple;
    }
}
