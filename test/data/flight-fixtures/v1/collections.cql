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

-- list and set map to List, map to Map with sorted keys; frozen and not frozen
-- Expected result: collections.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.collections (k int PRIMARY KEY, l list<int>, s set<text>, m map<text, int>, fl frozen<list<int>>, fs frozen<set<text>>, fm frozen<map<int, text>>);
INSERT INTO fixtures.collections JSON '{"k": 1, "l": [3, 1, 2], "s": ["b", "a"], "m": {"z": 26, "a": 1}, "fl": [1, 1], "fs": ["x"], "fm": {"2": "two", "1": "one"}}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.collections JSON '{"k": 2, "fl": [], "fs": [], "fm": {}}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.collections JSON '{"k": 3}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "l", "s", "m", "fl", "fs", "fm" FROM "fixtures"."collections" WHERE token("k") > ? AND token("k") <= ?;
