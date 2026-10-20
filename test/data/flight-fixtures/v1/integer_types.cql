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

-- tinyint, smallint, int and bigint map to Int8, Int16, Int32 and Int64
-- Expected result: integer_types.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.integer_types (k int PRIMARY KEY, i8 tinyint, i16 smallint, i32 int, i64 bigint);
INSERT INTO fixtures.integer_types JSON '{"k": 1, "i8": -128, "i16": -32768, "i32": -2147483648, "i64": -9223372036854775808}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.integer_types JSON '{"k": 2, "i8": 127, "i16": 32767, "i32": 2147483647, "i64": 9223372036854775807}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.integer_types JSON '{"k": 3, "i8": 0, "i16": 0, "i32": 0, "i64": 0}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.integer_types JSON '{"k": 4}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "i8", "i16", "i32", "i64" FROM "fixtures"."integer_types" WHERE token("k") > ? AND token("k") <= ?;
