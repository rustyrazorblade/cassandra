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

import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.metrics.BulkReadMetrics;
import org.apache.cassandra.utils.concurrent.Semaphore;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * The fixed pool that runs bulk read splits, one blocking task per split, with one slot per thread.  A
 * split that finds no free slot is rejected with {@code overloaded} instead of waiting in a queue.  Not on
 * SEP: the threads never time out.
 */
public final class BulkReadStage
{
    public static final String NAME = "BulkReadStage";

    private final ExecutorPlus executor;
    private final Semaphore slots;
    public final int threads;
    private final long slotWaitMillis;

    public BulkReadStage(int threads)
    {
        this(threads, SLOT_WAIT_MILLIS);
    }

    @VisibleForTesting
    BulkReadStage(int threads, long slotWaitMillis)
    {
        this.slotWaitMillis = slotWaitMillis;
        this.threads = threads;
        this.slots = Semaphore.newSemaphore(threads);
        this.executor = executorFactory().withJmxInternal()
                                         .configurePooled(NAME, threads)
                                         .withKeepAlive()
                                         .build();
    }

    /**
     * How long a split waits for a slot.  A split frees its slot just after its stream completes, so a
     * client that starts its next split as soon as the last one ends may find the slot still taken.
     */
    static final long SLOT_WAIT_MILLIS = 100;

    /** Runs the split on a free slot; throws {@code overloaded} when every slot stays busy for {@link #SLOT_WAIT_MILLIS}. */
    public void submit(Runnable split)
    {
        boolean acquired;
        try
        {
            acquired = slots.tryAcquire(1, slotWaitMillis, TimeUnit.MILLISECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            acquired = false;
        }
        if (!acquired)
        {
            BulkReadMetrics.rejectedOverloaded.inc();
            throw new BulkReadException(FlightErrorReason.OVERLOADED, "All " + threads + " bulk read slots are busy; back off or use the next replica");
        }
        try
        {
            executor.execute(() -> {
                try
                {
                    split.run();
                }
                finally
                {
                    slots.release(1);
                }
            });
        }
        catch (RuntimeException e)
        {
            slots.release(1);
            throw e;
        }
    }

    public int freeSlots()
    {
        return slots.permits();
    }

    public void shutdown() throws InterruptedException
    {
        executor.shutdownNow();
        executor.awaitTermination(1, TimeUnit.MINUTES);
    }
}
