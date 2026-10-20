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

package org.apache.cassandra.metrics;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Timer;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/** Node metrics of the Arrow Flight SQL bulk reads, per split. */
public final class BulkReadMetrics
{
    public static final String TYPE_NAME = "BulkRead";

    private static final MetricNameFactory factory = new DefaultNameFactory(TYPE_NAME);

    /** How long splits took, from the start of the read to the last batch. */
    public static final Timer latency = Metrics.timer(factory.createMetricName("BulkReadLatency"));
    /** Rows sent to clients. */
    public static final Counter rowsReturned = Metrics.counter(factory.createMetricName("BulkReadRowsReturned"));
    /** Value bytes sent to clients, before the Arrow framing. */
    public static final Counter bytesSent = Metrics.counter(factory.createMetricName("BulkReadBytesSent"));
    /** Tombstones the splits read; a bulk read never fails on tombstone_failure_threshold. */
    public static final Counter tombstonesScanned = Metrics.counter(factory.createMetricName("BulkReadTombstonesScanned"));
    /** Splits rejected with overloaded: no free bulk read slot. */
    public static final Counter rejectedOverloaded = Metrics.counter(factory.createMetricName("BulkReadRejectedOverloaded"));

    private BulkReadMetrics()
    {
    }
}
