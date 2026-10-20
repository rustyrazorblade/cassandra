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

-- duration maps to Interval(MonthDayNano)
-- Expected result: duration.arrow (Arrow IPC file, contract v1)
CREATE TABLE fixtures.duration (k int PRIMARY KEY, du duration);
INSERT INTO fixtures.duration JSON '{"k": 1, "du": "1y2mo3d4h5m6s7ms8us9ns"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.duration JSON '{"k": 2, "du": "-1mo2d3ns"}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
INSERT INTO fixtures.duration JSON '{"k": 3}' DEFAULT UNSET USING TIMESTAMP 1700000000000000;
-- The query of one split, with range_start and range_end bound to the split's token bounds:
SELECT "k", "du" FROM "fixtures"."duration" WHERE token("k") > ? AND token("k") <= ?;
