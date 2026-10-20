#!/bin/bash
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

# Builds the container image of the bulk read mock Flight SQL server.
#
# Run from the Cassandra source root after "ant jar build-test".  The image holds the Cassandra jar, its
# runtime jars and the compiled flight test classes (the mock, the fixture cases and the mapping tests).
#
# Usage: test/flight-mock/build-image.sh [tag]      (default tag: cassandra-flight-mock:<git short sha>)
# Run:   docker run --rm -p 9044:9044 <tag> --advertise localhost:9044
set -euo pipefail

root=$(pwd)
if [ ! -f "$root/build.xml" ] || [ ! -d "$root/build/test/classes/org/apache/cassandra/flight/mock" ]; then
  echo "error: run from the Cassandra source root after 'ant jar build-test'" >&2
  exit 1
fi
tag=${1:-cassandra-flight-mock:$(git rev-parse --short HEAD)}

context=$(mktemp -d "${TMPDIR:-/tmp}/flight-mock.XXXXXX")
trap 'rm -rf "$context"' EXIT
mkdir -p "$context/lib" "$context/classes/org/apache/cassandra"
cp "$root"/build/apache-cassandra-*.jar "$context/lib/"
cp "$root"/build/lib/jars/*.jar "$context/lib/"
cp -R "$root/build/test/classes/org/apache/cassandra/flight" "$context/classes/org/apache/cassandra/"
cp "$root/test/flight-mock/Dockerfile" "$root/test/flight-mock/logback.xml" "$context/"

docker build -t "$tag" "$context"
echo "Built $tag"
