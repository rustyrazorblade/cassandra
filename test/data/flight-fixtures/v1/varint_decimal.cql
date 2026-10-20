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

-- varint maps to two's complement Binary, decimal to Struct{unscaled, scale}
-- Expected result: varint_decimal.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.varint_decimal (k int PRIMARY KEY, vi varint, d decimal);
INSERT INTO fixtures.varint_decimal JSON '{"k": 1, "vi": 123456789012345678901234567890, "d": "-12345678901234567890.0123456789"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.varint_decimal JSON '{"k": 2, "vi": -1, "d": "1E+10"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.varint_decimal JSON '{"k": 3, "vi": 0, "d": "0.000"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.varint_decimal JSON '{"k": 4}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "vi", "d" FROM "fixtures"."varint_decimal" WHERE token("k") > ? AND token("k") <= ?;
