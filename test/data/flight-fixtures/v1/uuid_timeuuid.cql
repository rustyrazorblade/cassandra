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

-- uuid and timeuuid map to the arrow.uuid extension
-- Expected result: uuid_timeuuid.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.uuid_timeuuid (k int PRIMARY KEY, u uuid, tu timeuuid);
INSERT INTO fixtures.uuid_timeuuid JSON '{"k": 1, "u": "550e8400-e29b-41d4-a716-446655440000", "tu": "e3e2d6a0-6dd1-11ee-b962-0242ac120002"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.uuid_timeuuid JSON '{"k": 2}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "u", "tu" FROM "fixtures"."uuid_timeuuid" WHERE token("k") > ? AND token("k") <= ?;
