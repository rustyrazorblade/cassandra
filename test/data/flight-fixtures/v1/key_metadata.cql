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

-- column kind, key position and clustering order metadata; composite partition key
-- Expected result: key_metadata.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.key_metadata (a int, b text, c1 int, c2 text, v int, PRIMARY KEY ((a, b), c1, c2)) WITH CLUSTERING ORDER BY (c1 ASC, c2 DESC);
INSERT INTO fixtures.key_metadata JSON '{"a": 1, "b": "x", "c1": 1, "c2": "a", "v": 1}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.key_metadata JSON '{"a": 1, "b": "x", "c1": 1, "c2": "b", "v": 2}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.key_metadata JSON '{"a": 1, "b": "x", "c1": 2, "c2": "a", "v": 3}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.key_metadata JSON '{"a": 2, "b": "y", "c1": 1, "c2": "a", "v": 4}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "a", "b", "c1", "c2", "v" FROM "fixtures"."key_metadata" WHERE token("a", "b") > ? AND token("a", "b") <= ?;
