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
package org.apache.cassandra.config;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_JSONB_MAX_INPUT_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Covers the G1 config-hardening contract for the CEP guardrail knobs: the promoted knobs read from
 * cassandra.yaml/Config, the matching system property overrides that value at read time, and a non-positive
 * cap is rejected on load with a {@link ConfigurationException}.
 */
public class CqlGuardrailsConfigTest
{
    @BeforeClass
    public static void setupDatabaseDescriptor()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    // (a) with no system property set, the arena accessor returns the yaml/Config value.
    @Test
    public void arenaMaxQueryBytesReadsConfigWhenPropertyUnset()
    {
        System.clearProperty(CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.getKey());
        long original = DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_query_bytes;
        try
        {
            DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_query_bytes = 33554432L;
            assertThat(DatabaseDescriptor.getCqlArenaAggregationMaxQueryBytes()).isEqualTo(33554432L);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_query_bytes = original;
        }
    }

    // (b) when the system property is explicitly set, it wins over the yaml/Config value.
    @Test
    public void arenaMaxQueryBytesPropertyOverridesConfig()
    {
        long configValue = DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_query_bytes;
        long override = configValue + 4242L;
        CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.setLong(override);
        try
        {
            assertThat(CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.isPresent()).isTrue();
            assertThat(DatabaseDescriptor.getCqlArenaAggregationMaxQueryBytes()).isEqualTo(override);
        }
        finally
        {
            // Fully remove the property; reset() would re-set it to its default and leave it "present".
            System.clearProperty(CASSANDRA_CQL_ARENA_AGGREGATION_MAX_QUERY_BYTES.getKey());
        }
    }

    // The arena max_bytes knob keeps its grounded default: property and yaml both unset -> supplied default.
    @Test
    public void arenaMaxBytesUsesGroundedDefaultWhenUnset()
    {
        System.clearProperty(CASSANDRA_CQL_ARENA_AGGREGATION_MAX_BYTES.getKey());
        Long original = DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_bytes;
        try
        {
            DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_bytes = null;
            assertThat(DatabaseDescriptor.getCqlArenaAggregationMaxBytes(987654321L)).isEqualTo(987654321L);

            DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_bytes = 12345678L;
            assertThat(DatabaseDescriptor.getCqlArenaAggregationMaxBytes(987654321L)).isEqualTo(12345678L);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().cql_arena_aggregation_max_bytes = original;
        }
    }

    // (a) with no system property set, the jsonb accessor returns the yaml/Config value.
    @Test
    public void jsonbMaxInputBytesReadsConfigWhenPropertyUnset()
    {
        System.clearProperty(CASSANDRA_JSONB_MAX_INPUT_BYTES.getKey());
        long original = DatabaseDescriptor.getRawConfig().jsonb_max_input_bytes;
        try
        {
            DatabaseDescriptor.getRawConfig().jsonb_max_input_bytes = 4194304L;
            assertThat(DatabaseDescriptor.getJsonbMaxInputBytes()).isEqualTo(4194304L);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().jsonb_max_input_bytes = original;
        }
    }

    // (b) when the system property is explicitly set, it wins over the yaml/Config value.
    @Test
    public void jsonbMaxInputBytesPropertyOverridesConfig()
    {
        long configValue = DatabaseDescriptor.getRawConfig().jsonb_max_input_bytes;
        long override = configValue + 4242L;
        CASSANDRA_JSONB_MAX_INPUT_BYTES.setLong(override);
        try
        {
            assertThat(CASSANDRA_JSONB_MAX_INPUT_BYTES.isPresent()).isTrue();
            assertThat(DatabaseDescriptor.getJsonbMaxInputBytes()).isEqualTo(override);
        }
        finally
        {
            System.clearProperty(CASSANDRA_JSONB_MAX_INPUT_BYTES.getKey());
        }
    }

    // (c) a zero/negative cap is rejected on load with a ConfigurationException.
    @Test
    public void zeroArenaMaxQueryBytesFailsValidation()
    {
        try
        {
            assertThatThrownBy(() -> DatabaseDescriptor.unsafeDaemonInitialization(() -> {
                Config bad = DatabaseDescriptor.loadConfig();
                bad.cql_arena_aggregation_max_query_bytes = 0;
                return bad;
            })).isInstanceOf(ConfigurationException.class)
               .hasMessageContaining("cql_arena_aggregation_max_query_bytes");
        }
        finally
        {
            DatabaseDescriptor.unsafeDaemonInitialization(DatabaseDescriptor::loadConfig);
        }
    }

    @Test
    public void negativeJsonbMaxInputBytesFailsValidation()
    {
        try
        {
            assertThatThrownBy(() -> DatabaseDescriptor.unsafeDaemonInitialization(() -> {
                Config bad = DatabaseDescriptor.loadConfig();
                bad.jsonb_max_input_bytes = -1;
                return bad;
            })).isInstanceOf(ConfigurationException.class)
               .hasMessageContaining("jsonb_max_input_bytes");
        }
        finally
        {
            DatabaseDescriptor.unsafeDaemonInitialization(DatabaseDescriptor::loadConfig);
        }
    }
}
