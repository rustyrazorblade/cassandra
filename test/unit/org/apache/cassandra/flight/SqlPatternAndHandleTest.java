/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.flight;

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SqlPatternAndHandleTest
{
    @Test
    public void patterns()
    {
        assertThat(SqlPattern.matches(null, "anything")).isTrue();
        assertThat(SqlPattern.matches("%", "")).isTrue();
        assertThat(SqlPattern.matches("sa%", "sales")).isTrue();
        assertThat(SqlPattern.matches("sa%", "shop")).isFalse();
        assertThat(SqlPattern.matches("s_les", "sales")).isTrue();
        assertThat(SqlPattern.matches("s_les", "s_les")).isTrue();
        assertThat(SqlPattern.matches("s\\_les", "sales")).isFalse();
        assertThat(SqlPattern.matches("s\\_les", "s_les")).isTrue();
        assertThat(SqlPattern.matches("a\\%", "a%")).isTrue();
        assertThat(SqlPattern.matches("a\\%", "ab")).isFalse();
        assertThat(SqlPattern.matches("%_x", "x")).isFalse();
        assertThat(SqlPattern.matches("%_x", "ax")).isTrue();
    }

    @Test
    public void handlesAndTicketsRoundTrip()
    {
        BulkReadHandle unbound = BulkReadHandle.unbound("SELECT 1");
        assertThat(BulkReadHandle.deserialize(unbound.serialize()).sql).isEqualTo("SELECT 1");
        assertThat(BulkReadHandle.deserialize(unbound.serialize()).isBound()).isFalse();

        BulkReadHandle bound = new BulkReadHandle("SELECT 2", Arrays.asList(ByteBuffer.wrap(new byte[]{ 1, 2 }), null, ByteBuffer.allocate(0)));
        BulkReadHandle.Ticket ticket = new BulkReadHandle.Ticket(bound, 42, ByteBuffer.wrap(new byte[]{ 9 }));
        BulkReadHandle.Ticket back = BulkReadHandle.Ticket.deserialize(ticket.serialize());
        assertThat(back.epoch).isEqualTo(42);
        assertThat(back.startAfterPartitionKey).isEqualTo(ByteBuffer.wrap(new byte[]{ 9 }));
        assertThat(back.handle.sql).isEqualTo("SELECT 2");
        assertThat(back.handle.values).containsExactly(ByteBuffer.wrap(new byte[]{ 1, 2 }), null, ByteBuffer.allocate(0));

        assertThatThrownBy(() -> BulkReadHandle.deserialize(new byte[]{ 7, 7 })).isInstanceOf(BulkReadException.class);
        assertThatThrownBy(() -> BulkReadHandle.Ticket.deserialize(new byte[]{ 1 })).isInstanceOf(BulkReadException.class);
    }
}
