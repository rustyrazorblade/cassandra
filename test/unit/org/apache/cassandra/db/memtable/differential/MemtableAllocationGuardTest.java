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

package org.apache.cassandra.db.memtable.differential;

import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks that the flush tests run on the memtable allocation type the JVM was asked for, and that
 * {@link MemtableAllocationGuard} notices when a test changes the config value instead.
 */
public class MemtableAllocationGuardTest extends CQLTester
{
    @Test
    public void jvmRunsTheRequestedAllocationType()
    {
        MemtableAllocationGuard.assertJvmAllocationType();
    }

    @Test
    public void everyMemtableUsesTheJvmAllocator()
    {
        for (String memtable : new String[]{ "skiplist", "skiplist_sharded", "trie" })
        {
            createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH memtable = '" + memtable + "'");
            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 'a')");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            MemtableAllocationGuard.assertMemtable(cfs.getCurrentMemtable(), MemtableAllocationGuard.memtableClassFor(memtable));
        }
    }

    /** Changing the config value does not change the memtable pool, so the guard must fail. */
    @Test
    public void guardFailsWhenTheConfigValueIsChanged()
    {
        Config.MemtableAllocationType original = DatabaseDescriptor.getMemtableAllocationType();
        Config.MemtableAllocationType other = original == Config.MemtableAllocationType.offheap_objects
                                              ? Config.MemtableAllocationType.heap_buffers
                                              : Config.MemtableAllocationType.offheap_objects;
        DatabaseDescriptor.getRawConfig().memtable_allocation_type = other;
        try
        {
            assertThatThrownBy(MemtableAllocationGuard::assertJvmAllocationType)
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("differs from the memtable pool in use");
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().memtable_allocation_type = original;
        }
    }
}
