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

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.ShardedSkipListMemtable;
import org.apache.cassandra.db.memtable.SkipListMemtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.utils.memory.HeapPool;
import org.apache.cassandra.utils.memory.MemtableAllocator;
import org.apache.cassandra.utils.memory.MemtablePool;
import org.apache.cassandra.utils.memory.NativeAllocator;
import org.apache.cassandra.utils.memory.NativePool;
import org.apache.cassandra.utils.memory.SlabAllocator;
import org.apache.cassandra.utils.memory.SlabPool;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Checks which memtable allocation type and memtable class a flush test really runs on.
 * <p>
 * The memtable pool ({@link AbstractAllocatorMemtable#MEMORY_POOL}) and the trie buffer type
 * ({@link TrieMemtable#BUFFER_TYPE}) are static, and are fixed from the config when their class
 * loads.  Changing {@code memtable_allocation_type} in the config later does not change the
 * memory a memtable uses; it only makes the config disagree with it.  So each allocation type
 * runs in its own JVM, chosen with
 * {@code -Dcassandra.config.allow_system_properties=true -Dcassandra.settings.memtable_allocation_type=<type>},
 * and these checks fail when the JVM does not run the type it was asked for.
 */
public final class MemtableAllocationGuard
{
    /** The system property that selects the JVM's allocation type for a flush test run. */
    public static final String ALLOCATION_TYPE_PROPERTY = "cassandra.settings.memtable_allocation_type";

    private MemtableAllocationGuard()
    {
    }

    /** The allocation type of the memtable pool this JVM actually uses. */
    public static Config.MemtableAllocationType allocationTypeInUse()
    {
        MemtablePool pool = AbstractAllocatorMemtable.MEMORY_POOL;
        if (pool instanceof NativePool)
            return Config.MemtableAllocationType.offheap_objects;
        // heap_buffers builds its SlabPool with no off-heap space; offheap_buffers gives it some.
        if (pool instanceof SlabPool)
            return pool.offHeap.limit == 0 ? Config.MemtableAllocationType.heap_buffers
                                           : Config.MemtableAllocationType.offheap_buffers;
        if (pool instanceof HeapPool.Logged)
            return Config.MemtableAllocationType.unslabbed_heap_buffers_logged;
        if (pool instanceof HeapPool)
            return Config.MemtableAllocationType.unslabbed_heap_buffers;
        throw new AssertionError("unknown memtable pool " + pool.getClass().getName());
    }

    /**
     * Fails unless the memtable pool in use, the config value, the trie buffer type and the
     * requested type (when {@link #ALLOCATION_TYPE_PROPERTY} is set) all agree.
     */
    public static void assertJvmAllocationType()
    {
        Config.MemtableAllocationType inUse = allocationTypeInUse();
        assertEquals("the config's memtable_allocation_type differs from the memtable pool in use; " +
                     "a test changed the config, which does not change the pool",
                     inUse, DatabaseDescriptor.getMemtableAllocationType());
        assertEquals("TrieMemtable.BUFFER_TYPE differs from the memtable pool in use",
                     inUse.toBufferType(), TrieMemtable.BUFFER_TYPE);

        String requested = System.getProperty(ALLOCATION_TYPE_PROPERTY); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        if (requested != null)
            assertEquals("this JVM was asked for memtable_allocation_type=" + requested + " but does not run it; " +
                         "is -Dcassandra.config.allow_system_properties=true set?",
                         Config.MemtableAllocationType.valueOf(requested), inUse);
    }

    /**
     * Fails unless {@code memtable} is of {@code expectedClass} and its allocator is the one the
     * JVM's allocation type creates.
     */
    public static void assertMemtable(Memtable memtable, Class<? extends Memtable> expectedClass)
    {
        assertEquals("memtable class under test", expectedClass, memtable.getClass());
        assertAllocator(memtable);
    }

    /** Fails unless {@code memtable}'s allocator is the one the JVM's allocation type creates. */
    public static void assertAllocator(Memtable memtable)
    {
        assertTrue("memtable " + memtable.getClass().getName() + " has no memtable allocator",
                   memtable instanceof AbstractAllocatorMemtable);
        MemtableAllocator allocator = ((AbstractAllocatorMemtable) memtable).getAllocator();
        Config.MemtableAllocationType inUse = allocationTypeInUse();
        // NoOp and CloneToHeap are package-private in utils.memory, so compare by name.
        String ensureOnHeap = allocator.ensureOnHeap().getClass().getSimpleName();
        switch (inUse)
        {
            case offheap_objects:
                assertTrue("expected a NativeAllocator, got " + allocator.getClass().getName(), allocator instanceof NativeAllocator);
                return;
            case offheap_buffers:
                assertTrue("expected a SlabAllocator, got " + allocator.getClass().getName(), allocator instanceof SlabAllocator);
                assertEquals("an off-heap SlabAllocator copies rows to heap for readers", "CloneToHeap", ensureOnHeap);
                return;
            case heap_buffers:
                assertTrue("expected a SlabAllocator, got " + allocator.getClass().getName(), allocator instanceof SlabAllocator);
                assertEquals("an on-heap SlabAllocator does not copy", "NoOp", ensureOnHeap);
                return;
            case unslabbed_heap_buffers:
            case unslabbed_heap_buffers_logged:
                assertTrue("expected a HeapPool allocator, got " + allocator.getClass().getName(),
                           allocator.getClass().getEnclosingClass() == HeapPool.class
                           || allocator.getClass().getEnclosingClass() == HeapPool.Logged.class);
                assertEquals("a heap allocator does not copy", "NoOp", ensureOnHeap);
                return;
            default:
                fail("unknown allocation type " + inUse);
        }
    }

    /** The memtable class a table option such as {@code memtable = 'trie'} selects in test/conf. */
    public static Class<? extends Memtable> memtableClassFor(String memtableConfiguration)
    {
        switch (memtableConfiguration)
        {
            case "skiplist":
                return SkipListMemtable.class;
            case "skiplist_sharded":
                return ShardedSkipListMemtable.class;
            case "trie":
                return TrieMemtable.class;
            default:
                throw new IllegalArgumentException("no memtable class known for configuration " + memtableConfiguration);
        }
    }
}
