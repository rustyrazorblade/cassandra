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

-- token(...) is Int64; WRITETIME is Timestamp(us) and TTL is Int32, lists of them for a non-frozen collection
-- Expected result: writetime_ttl.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.writetime_ttl (k int PRIMARY KEY, v int, l list<int>);
INSERT INTO fixtures.writetime_ttl JSON '{"k": 1, "v": 1, "l": [1, 2]}' DEFAULT UNSET USING TIMESTAMP 1700000000000001 AND TTL 86400;
INSERT INTO fixtures.writetime_ttl JSON '{"k": 2, "v": 2}' DEFAULT UNSET USING TIMESTAMP 1600000000000000;
INSERT INTO fixtures.writetime_ttl JSON '{"k": 3}' DEFAULT UNSET USING TIMESTAMP 1600000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT token("k") AS "token_k", "k", "v", WRITETIME("v") AS "writetime_v", TTL("v") AS "ttl_v", WRITETIME("l") AS "writetime_l", TTL("l") AS "ttl_l" FROM "fixtures"."writetime_ttl" WHERE token("k") > ? AND token("k") <= ?;
