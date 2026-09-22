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
package org.apache.cassandra.cql3;

import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.metrics.CepGuardrailMetrics;
import org.apache.cassandra.utils.MonotonicClock;

/**
 * A wall-clock deadline for a CQL in-memory transform: the arena sort and materialize, and the join build
 * and probe.  The transform runs on the request thread AFTER the base rows are read, so the read RPC
 * timeout no longer applies.  This deadline bounds only that CPU-bound work.  If it expires, a fast query
 * is unaffected; a slow one fails with {@link InvalidRequestException} instead of holding scratch open.
 *
 * <p>Arm one deadline at the start of a transform with {@link #arm()}, then call {@link #check()} at a
 * cheap cadence inside the loop.  Check at stage entry and at every {@link #CHECK_INTERVAL} iterations of
 * an O(n) loop; never on the per-compare hot path, so the sort keeps its performance.
 *
 * <p>The cap is configured by {@code cassandra.cql.transform_timeout_ms} (or the {@code cql_transform_timeout_ms}
 * yaml setting).  A value of 0 or less disables the cap; {@link #arm()} then returns a deadline whose
 * {@link #check()} never throws.
 */
public final class CqlTransformDeadline
{
    /** Iteration cadence for a loop's {@link #check()} calls.  A power of two so callers can mask. */
    public static final int CHECK_INTERVAL = 1024;
    /** Mask for {@code (i & CHECK_MASK) == 0}, equivalent to {@code i % CHECK_INTERVAL == 0}. */
    public static final int CHECK_MASK = CHECK_INTERVAL - 1;

    private static final long NO_DEADLINE = Long.MIN_VALUE;

    // Test hook: arm() sets a deadline already in the past, so the first check() throws.  This makes the
    // timeout deterministic in a test without depending on how long a tiny transform takes.
    @VisibleForTesting
    public static volatile boolean forceExpiredForTest = false;

    private final long deadlineNanos;
    private final long timeoutNanos;

    private CqlTransformDeadline(long deadlineNanos, long timeoutNanos)
    {
        this.deadlineNanos = deadlineNanos;
        this.timeoutNanos = timeoutNanos;
    }

    /**
     * Arm a deadline from the configured cap, measured from now.  If the cap is disabled (0 or less), the
     * returned deadline never expires.
     */
    public static CqlTransformDeadline arm()
    {
        long timeoutNanos = DatabaseDescriptor.getCqlTransformTimeout(TimeUnit.NANOSECONDS);
        if (timeoutNanos <= 0)
            return new CqlTransformDeadline(NO_DEADLINE, 0);
        long now = MonotonicClock.Global.preciseTime.now();
        long deadline = forceExpiredForTest ? now - 1 : now + timeoutNanos;
        return new CqlTransformDeadline(deadline, timeoutNanos);
    }

    /**
     * Fail the query if the deadline has passed.  Cheap: one clock read and one comparison.  Does nothing
     * when the cap is disabled.
     *
     * @throws InvalidRequestException if the transform has run past its wall-clock cap
     */
    public void check()
    {
        if (deadlineNanos != NO_DEADLINE && MonotonicClock.Global.preciseTime.now() >= deadlineNanos)
        {
            CepGuardrailMetrics.instance.transformTimeoutRejected();
            throw new InvalidRequestException(String.format(
                "CQL in-memory transform exceeded the %d ms cap (cassandra.cql.transform_timeout_ms); " +
                "the query was cancelled to free scratch",
                TimeUnit.NANOSECONDS.toMillis(timeoutNanos)));
        }
    }
}
