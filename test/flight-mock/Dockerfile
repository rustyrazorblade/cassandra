#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# The bulk read mock Flight SQL server.  Build the context with build-image.sh.
FROM eclipse-temurin:25-jre

COPY lib/ /opt/flight-mock/lib/
COPY classes/ /opt/flight-mock/classes/
COPY logback.xml /opt/flight-mock/

EXPOSE 9044
ENTRYPOINT ["java", \
            "--add-opens", "java.base/java.nio=ALL-UNNAMED", \
            "--add-opens", "java.base/java.io=ALL-UNNAMED", \
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED", \
            "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", \
            "--enable-native-access=ALL-UNNAMED", \
            "-Dlogback.configurationFile=/opt/flight-mock/logback.xml", \
            "-Dcassandra.storagedir=/tmp/cassandra", \
            "-cp", "/opt/flight-mock/classes:/opt/flight-mock/lib/*", \
            "org.apache.cassandra.flight.mock.MockFlightSqlServer"]
CMD ["--host", "0.0.0.0", "--port", "9044"]
