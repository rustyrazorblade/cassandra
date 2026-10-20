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

-- float and double map to Float32 and Float64
-- Expected result: float_double.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.float_double (k int PRIMARY KEY, f float, d double);
INSERT INTO fixtures.float_double JSON '{"k": 1, "f": 1.5, "d": -2.25}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.float_double JSON '{"k": 2, "f": "NaN", "d": "Infinity"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.float_double JSON '{"k": 3, "f": 3.4028235E38, "d": 4.9E-324}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.float_double JSON '{"k": 4}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "f", "d" FROM "fixtures"."float_double" WHERE token("k") > ? AND token("k") <= ?;
