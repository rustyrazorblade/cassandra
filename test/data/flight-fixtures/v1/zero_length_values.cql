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

-- a zero-length value of a fixed-width type is null; text and blob keep it
-- Expected result: zero_length_values.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.zero_length_values (k int PRIMARY KEY, i int, bi bigint, u uuid, ts timestamp, d decimal, t text, bl blob);
INSERT INTO fixtures.zero_length_values JSON '{"k": 1, "i": "", "bi": "", "u": "", "ts": "", "d": "", "t": "", "bl": "0x"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "i", "bi", "u", "ts", "d", "t", "bl" FROM "fixtures"."zero_length_values" WHERE token("k") > ? AND token("k") <= ?;
