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

-- boolean maps to Bool, blob to Binary
-- Expected result: boolean_blob.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.boolean_blob (k int PRIMARY KEY, b boolean, bl blob);
INSERT INTO fixtures.boolean_blob JSON '{"k": 1, "b": true, "bl": "0x00ff10"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.boolean_blob JSON '{"k": 2, "b": false, "bl": "0x"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.boolean_blob JSON '{"k": 3}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "b", "bl" FROM "fixtures"."boolean_blob" WHERE token("k") > ? AND token("k") <= ?;
