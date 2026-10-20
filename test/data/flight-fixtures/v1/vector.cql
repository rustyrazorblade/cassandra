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

-- vector<T, n> maps to FixedSizeList<T>(n)
-- Expected result: vector.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.vector (k int PRIMARY KEY, fv vector<float, 3>, tv vector<text, 2>);
INSERT INTO fixtures.vector JSON '{"k": 1, "fv": [1.5, -2.0, 3.25], "tv": ["a", "bc"]}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.vector JSON '{"k": 2}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "fv", "tv" FROM "fixtures"."vector" WHERE token("k") > ? AND token("k") <= ?;
