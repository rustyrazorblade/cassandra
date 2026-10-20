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

-- tuple maps to Struct by position, UDT to Struct by field name
-- Expected result: tuple_udt.arrow (Arrow IPC file, contract v1)
CREATE TYPE fixtures.address (street text, zip int, tags frozen<set<text>>);
CREATE TABLE fixtures.tuple_udt (k int PRIMARY KEY, tp frozen<tuple<int, text, double>>, addr frozen<address>, addrs map<text, frozen<address>>);
INSERT INTO fixtures.tuple_udt JSON '{"k": 1, "tp": [1, "one", 1.5], "addr": {"street": "Main", "zip": 12345, "tags": ["home"]}, "addrs": {"work": {"street": "Elm", "zip": 1}}}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.tuple_udt JSON '{"k": 2, "tp": [2, null, null], "addr": {"street": "Oak"}}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.tuple_udt JSON '{"k": 3}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "tp", "addr", "addrs" FROM "fixtures"."tuple_udt" WHERE token("k") > ? AND token("k") <= ?;
