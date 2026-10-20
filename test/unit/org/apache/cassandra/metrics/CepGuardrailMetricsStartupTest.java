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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The arena gauges must be registered by the startup call, before the first rejection marks a meter.
 */
public class CepGuardrailMetricsStartupTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void initRegistersTheGaugesBeforeAnyRejection()
    {
        assertThat(Metrics.getNames()).noneMatch(n -> n.contains("CepGuardrails"));

        CepGuardrailMetrics.init();

        assertThat(Metrics.getNames()).anyMatch(n -> n.contains("CepGuardrails") && n.contains("LiveScratchBytes"))
                                      .anyMatch(n -> n.contains("CepGuardrails") && n.contains("ScratchCeilingBytes"))
                                      .anyMatch(n -> n.contains("CepGuardrails") && n.contains("TotalRejected"));
        assertThat(CepGuardrailMetrics.instance.totalRejected.getCount()).isZero();
    }
}
