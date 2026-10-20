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

import org.junit.Test;

import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class BulkReadStageTest
{
    /** A split that comes while every slot is busy waits for one to be freed, up to the slot wait. */
    @Test
    public void aSplitWaitsForASlotThatIsBeingFreed() throws Exception
    {
        BulkReadStage stage = new BulkReadStage(2, TimeUnit.MINUTES.toMillis(1));
        try
        {
            CountDownLatch hold = CountDownLatch.newCountDownLatch(1);
            stage.submit(hold::awaitUninterruptibly);
            stage.submit(hold::awaitUninterruptibly);
            java.util.concurrent.atomic.AtomicReference<Throwable> failure = new java.util.concurrent.atomic.AtomicReference<>();
            Thread waiter = new Thread(() -> {
                try
                {
                    stage.submit(() -> {});
                }
                catch (Throwable t)
                {
                    failure.set(t);
                }
            });
            waiter.start();
            await().atMost(10, TimeUnit.SECONDS).until(() -> waiter.getState() == Thread.State.TIMED_WAITING || !waiter.isAlive());
            hold.decrement();
            waiter.join();
            assertThat(failure.get()).isNull();
            await().atMost(10, TimeUnit.SECONDS).until(() -> stage.freeSlots() == 2);
        }
        finally
        {
            stage.shutdown();
        }
    }

    @Test
    public void aSplitWithNoFreeSlotIsOverloaded() throws Exception
    {
        BulkReadStage stage = new BulkReadStage(2);
        try
        {
            CountDownLatch release = CountDownLatch.newCountDownLatch(1);
            CountDownLatch running = CountDownLatch.newCountDownLatch(2);
            for (int i = 0; i < 2; i++)
                stage.submit(() -> {
                    running.decrement();
                    release.awaitUninterruptibly();
                });
            assertThat(running.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(stage.freeSlots()).isZero();
            assertThatThrownBy(() -> stage.submit(() -> {})).isInstanceOf(BulkReadException.class)
                                                           .extracting(e -> ((BulkReadException) e).reason)
                                                           .isEqualTo(FlightErrorReason.OVERLOADED);
            release.decrement();
            await().atMost(10, TimeUnit.SECONDS).until(() -> stage.freeSlots() == 2);

            // A split that throws gives its slot back too.
            stage.submit(() -> { throw new RuntimeException("expected"); });
            await().atMost(10, TimeUnit.SECONDS).until(() -> stage.freeSlots() == 2);
        }
        finally
        {
            stage.shutdown();
        }
    }
}
