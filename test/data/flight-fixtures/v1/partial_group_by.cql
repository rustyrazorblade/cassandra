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

-- partial aggregates with GROUP BY: one row per group in each split
-- Expected result: partial_group_by.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.partial_group_by (id int PRIMARY KEY, country text, amount int, price double);
INSERT INTO fixtures.partial_group_by JSON '{"id": 1, "country": "US", "amount": 2147483647, "price": 1.5}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.partial_group_by JSON '{"id": 2, "country": "US", "amount": 2147483647, "price": 2.5}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.partial_group_by JSON '{"id": 3, "country": "FR", "amount": -5, "price": 0.25}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.partial_group_by JSON '{"id": 4, "country": "FR"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "country", count(*) AS "n", sum("amount") AS "s", min("amount") AS "lo", max("amount") AS "hi", avg("amount") AS "a", sum("price") AS "ps" FROM "fixtures"."partial_group_by" WHERE token("id") > ? AND token("id") <= ? GROUP BY "country";
