#!/usr/bin/env bash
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

# Entrypoint for the Flight SQL image.  It takes the same environment
# variables as the Docker Official `cassandra` image (CASSANDRA_LISTEN_ADDRESS,
# CASSANDRA_SEEDS, CASSANDRA_CLUSTER_NAME, and so on), so it can replace it.
# Other cassandra.yaml settings can be set with CASSANDRA_SETTINGS_<NAME> when
# CASSANDRA_ALLOW_CONFIG_ENVIRONMENT_VARIABLES=true.
set -e

# No arguments, or only options: run Cassandra in the foreground.
if [ "$#" -eq 0 ] || [ "${1#-}" != "$1" ]; then
    set -- cassandra -f "$@"
fi

# Started as root: give the data and config dirs to cassandra, then rerun
# this script as that user.
if [ "$1" = 'cassandra' ] && [ "$(id -u)" = '0' ]; then
    find "$CASSANDRA_CONF" /var/lib/cassandra /var/log/cassandra \
        \! -user cassandra -exec chown cassandra '{}' +
    exec gosu cassandra "${BASH_SOURCE[0]}" "$@"
fi

# The first IPv4 address that is not loopback or link-local.
first_ip() {
    ip address | awk '
        $1 != "inet" { next }
        $NF == "lo" { next }
        $2 ~ /^127[.]/ { next }
        $2 ~ /^169[.]254[.]/ { next }
        { sub(/\/.+$/, "", $2); print $2; exit }
    '
}

# sed -i without a rename, so it also works on a bind-mounted file.
sed_in_place() {
    local file="$1"; shift
    local tmp
    tmp="$(mktemp)"
    sed "$@" "$file" > "$tmp"
    cat "$tmp" > "$file"
    rm "$tmp"
}

if [ "$1" = 'cassandra' ]; then
    : "${CASSANDRA_RPC_ADDRESS:=0.0.0.0}"
    : "${CASSANDRA_LISTEN_ADDRESS:=auto}"
    if [ "$CASSANDRA_LISTEN_ADDRESS" = 'auto' ]; then
        CASSANDRA_LISTEN_ADDRESS="$(first_ip)"
    fi
    : "${CASSANDRA_BROADCAST_ADDRESS:=$CASSANDRA_LISTEN_ADDRESS}"
    if [ "$CASSANDRA_BROADCAST_ADDRESS" = 'auto' ]; then
        CASSANDRA_BROADCAST_ADDRESS="$(first_ip)"
    fi
    : "${CASSANDRA_BROADCAST_RPC_ADDRESS:=$CASSANDRA_BROADCAST_ADDRESS}"
    if [ -n "${CASSANDRA_NAME:-}" ]; then
        : "${CASSANDRA_SEEDS:=cassandra}"
    fi
    : "${CASSANDRA_SEEDS:=$CASSANDRA_BROADCAST_ADDRESS}"
    export CASSANDRA_RPC_ADDRESS CASSANDRA_LISTEN_ADDRESS CASSANDRA_BROADCAST_ADDRESS \
           CASSANDRA_BROADCAST_RPC_ADDRESS CASSANDRA_SEEDS

    sed_in_place "$CASSANDRA_CONF/cassandra.yaml" \
        -r 's/(- seeds:).*/\1 "'"$CASSANDRA_SEEDS"'"/'

    for yaml in broadcast_address broadcast_rpc_address cluster_name endpoint_snitch \
                listen_address num_tokens rpc_address; do
        var="CASSANDRA_${yaml^^}"
        val="${!var:-}"
        if [ -n "$val" ]; then
            sed_in_place "$CASSANDRA_CONF/cassandra.yaml" \
                -r 's/^(# )?('"$yaml"':).*/\2 '"$val"'/'
        fi
    done

    for rackdc in dc rack; do
        var="CASSANDRA_${rackdc^^}"
        val="${!var:-}"
        if [ -n "$val" ]; then
            sed_in_place "$CASSANDRA_CONF/cassandra-rackdc.properties" \
                -r 's/^('"$rackdc"'=).*/\1'"$val"'/'
        fi
    done
fi

exec "$@"
