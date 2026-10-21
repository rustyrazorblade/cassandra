# syntax=docker/dockerfile:1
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

# Cassandra with the Arrow Flight SQL server turned on.  It is built from the
# binary tarball of this branch (ant artifacts) by
# .github/workflows/flight-image.yaml.  The layout matches the Docker Official
# `cassandra` image: CASSANDRA_HOME=/opt/cassandra, config in /etc/cassandra,
# data in the /var/lib/cassandra volume.
#
# Build args:
#   BASE_IMAGE  JRE base image.  JDK 25 runs the server with generational ZGC
#               from conf/jvm25-server.options.
#   TARBALL     the apache-cassandra-*-bin.tar.gz, relative to the context.

ARG BASE_IMAGE=eclipse-temurin:25-jre-noble

FROM ${BASE_IMAGE}

RUN set -eux; \
    groupadd -r cassandra --gid=999; \
    useradd -r -g cassandra --uid=999 cassandra

# libjemalloc2  allocator that bin/cassandra preloads
# procps        cassandra-env.sh calls free
# python3       cqlsh
# iproute2      the entrypoint finds the node IP with ip
# numactl       bin/cassandra uses it when present
# gosu          the entrypoint drops root
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        libjemalloc2 procps python3 iproute2 numactl gosu; \
    rm -rf /var/lib/apt/lists/*; \
    gosu nobody true; \
    # bin/cassandra looks for libjemalloc.so, not the packaged .so.2 (CASSANDRA-15767).
    ln -sT "$(readlink -e /usr/lib/*/libjemalloc.so.2)" /usr/local/lib/libjemalloc.so; \
    ldconfig

ENV CASSANDRA_HOME=/opt/cassandra
ENV CASSANDRA_CONF=/etc/cassandra
ENV PATH=$CASSANDRA_HOME/bin:$PATH

ARG TARBALL
COPY ${TARBALL} /tmp/cassandra-bin.tgz

RUN set -eux; \
    mkdir -p "$CASSANDRA_HOME"; \
    tar --extract --file /tmp/cassandra-bin.tgz --directory "$CASSANDRA_HOME" --strip-components 1; \
    rm /tmp/cassandra-bin.tgz; \
    mv "$CASSANDRA_HOME/conf" "$CASSANDRA_CONF"; \
    ln -sT "$CASSANDRA_CONF" "$CASSANDRA_HOME/conf"; \
    # Turn the Flight SQL server on.
    sed -i -r \
        -e 's/^# start_flight_sql: .*/start_flight_sql: true/' \
        -e 's/^# flight_sql_port: .*/flight_sql_port: 9044/' \
        "$CASSANDRA_CONF/cassandra.yaml"; \
    grep -qx 'start_flight_sql: true' "$CASSANDRA_CONF/cassandra.yaml"; \
    grep -qx 'flight_sql_port: 9044' "$CASSANDRA_CONF/cassandra.yaml"; \
    mkdir -p /var/lib/cassandra /var/log/cassandra; \
    chown -R cassandra:cassandra "$CASSANDRA_CONF" /var/lib/cassandra /var/log/cassandra; \
    chmod 1777 "$CASSANDRA_CONF" /var/lib/cassandra /var/log/cassandra; \
    chmod -R a+rwX "$CASSANDRA_CONF"; \
    ln -sT /var/lib/cassandra "$CASSANDRA_HOME/data"; \
    ln -sT /var/log/cassandra "$CASSANDRA_HOME/logs"; \
    cassandra -v

VOLUME /var/lib/cassandra

COPY docker-entrypoint.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/docker-entrypoint.sh
ENTRYPOINT ["docker-entrypoint.sh"]

# Last, so a new commit does not invalidate the layers above.
ARG OCI_REVISION
ARG OCI_SOURCE
ARG OCI_VERSION
ARG OCI_CREATED
ARG OCI_REF_NAME
LABEL org.opencontainers.image.title="Cassandra with Arrow Flight SQL" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.source="${OCI_SOURCE}" \
      org.opencontainers.image.revision="${OCI_REVISION}" \
      org.opencontainers.image.version="${OCI_VERSION}" \
      org.opencontainers.image.created="${OCI_CREATED}" \
      org.opencontainers.image.ref.name="${OCI_REF_NAME}"

# 7000 internode, 7001 internode TLS, 7199 JMX, 9042 CQL, 9044 Flight SQL
EXPOSE 7000 7001 7199 9042 9044
CMD ["cassandra", "-f"]
