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

-- inet maps to Binary of 4 or 16 bytes
-- Expected result: inet.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.inet (k int PRIMARY KEY, ip inet);
INSERT INTO fixtures.inet JSON '{"k": 1, "ip": "127.0.0.1"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.inet JSON '{"k": 2, "ip": "2001:db8::1"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.inet JSON '{"k": 3}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "ip" FROM "fixtures"."inet" WHERE token("k") > ? AND token("k") <= ?;
