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

-- partial aggregates with no GROUP BY and no matching row: count 0, sum null
-- Expected result: partial_global_no_rows.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.partial_global_no_rows (id int PRIMARY KEY, amount int);
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT count(*) AS "n", sum("amount") AS "s", min("amount") AS "lo" FROM "fixtures"."partial_global_no_rows" WHERE token("id") > ? AND token("id") <= ?;
