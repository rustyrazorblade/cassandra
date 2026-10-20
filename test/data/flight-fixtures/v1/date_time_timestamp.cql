-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- date maps to Date32, time to Time64(ns), timestamp to Timestamp(ms, UTC)
-- Expected result: date_time_timestamp.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.date_time_timestamp (k int PRIMARY KEY, d date, t time, ts timestamp);
INSERT INTO fixtures.date_time_timestamp JSON '{"k": 1, "d": "1970-01-01", "t": "00:00:00", "ts": "1970-01-01 00:00:00.000+0000"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.date_time_timestamp JSON '{"k": 2, "d": "2024-02-29", "t": "23:59:59.999999999", "ts": 1700000000123}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.date_time_timestamp JSON '{"k": 3, "d": "1900-01-01", "t": "12:00:00.000000001", "ts": "1969-12-31 23:59:59.999+0000"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.date_time_timestamp JSON '{"k": 4}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "d", "t", "ts" FROM "fixtures"."date_time_timestamp" WHERE token("k") > ? AND token("k") <= ?;
