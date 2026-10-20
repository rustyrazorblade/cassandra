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

import java.util.List;

/**
 * Names and values of the bulk read client contract (CASSANDRA_BULK_READ_INTEGRATION.md).  The mock
 * server uses the same constants, so both servers speak one contract.
 */
public final class FlightSqlContract
{
    /** The contract version this node speaks. */
    public static final String CONTRACT_VERSION = "1";
    public static final List<String> SUPPORTED_CONTRACT_VERSIONS = List.of(CONTRACT_VERSION);

    // Request headers and the error trailer.
    public static final String CONTRACT_VERSION_HEADER = "cassandra-contract-version";
    public static final String PLAN_EPOCH_HEADER = "cassandra-plan-epoch";
    public static final String START_AFTER_PARTITION_KEY_HEADER = "cassandra-start-after-partition-key";
    public static final String ERROR_REASON_TRAILER = "cassandra-error-reason";

    // Field metadata keys.
    public static final String TYPE_NAME = "ARROW:FLIGHT:SQL:TYPE_NAME";
    public static final String COLUMN_KIND = "cassandra.column_kind";
    public static final String POSITION = "cassandra.position";
    public static final String CLUSTERING_ORDER = "cassandra.clustering_order";
    public static final String PARTIAL_STATE = "cassandra.partial_state";

    // Batch metadata keys.  The token and key name the last complete partition: the last one whose final row was sent.
    public static final String LAST_PARTITION_TOKEN = "cassandra.last_partition_token";
    public static final String LAST_PARTITION_KEY = "cassandra.last_partition_key";
    public static final String COMPLETE_ROWS = "cassandra.complete_rows";

    // Custom GetSqlInfo ids, from 10000.
    public static final int SQL_INFO_SUPPORTED_CONTRACT_VERSIONS = 10000;
    public static final int SQL_INFO_FEATURES = 10001;
    public static final int SQL_INFO_PUSHED_FILTER_OPERATORS = 10002;
    public static final int SQL_INFO_PARTITIONER = 10003;
    public static final int SQL_INFO_BULK_READ_SLOTS = 10004;

    // Values of the features entry.
    public static final String FEATURE_PREPARED_STATEMENTS = "prepared_statements";
    public static final String FEATURE_PARTIAL_AGGREGATES = "partial_aggregates";

    /** Values of the pushed filter operators entry: the WHERE operators of section 8. */
    public static final List<String> PUSHED_FILTER_OPERATORS = List.of("=", "<", "<=", ">", ">=", "IN",
                                                                       "CONTAINS", "CONTAINS KEY", "map element =");

    private FlightSqlContract()
    {
    }
}
