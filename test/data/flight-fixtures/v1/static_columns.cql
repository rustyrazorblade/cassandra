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

-- a static column is repeated on every row of its partition; a partition with only static data gives one row with null clustering
-- Expected result: static_columns.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.static_columns (k int, c int, s text static, v int, PRIMARY KEY (k, c));
INSERT INTO fixtures.static_columns JSON '{"k": 1, "c": 1, "s": "shared", "v": 10}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.static_columns JSON '{"k": 1, "c": 2, "v": 20}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.static_columns JSON '{"k": 2, "s": "static only"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "c", "s", "v" FROM "fixtures"."static_columns" WHERE token("k") > ? AND token("k") <= ?;
