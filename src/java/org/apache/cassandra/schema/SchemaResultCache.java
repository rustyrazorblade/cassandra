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
package org.apache.cassandra.schema;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.ResultSet;

/**
 * Caches the serialized row payload of reads against {@code system_schema.*} tables, keyed by the schema
 * epoch. The content of those tables changes only when the schema changes, and every schema change advances
 * the TCM epoch, so the epoch is a correct, monotonic invalidation key: a bump rotates the cache to a fresh
 * empty generation, and stale bytes are dropped.
 *
 * <p>Only the row section of the native-protocol response is cached (see {@link ResultSet#encodeRows}); it is
 * protocol-version and client independent. The response metadata is still encoded per request, so
 * skip-metadata, result-metadata-id and paging remain correct.
 *
 * <p>Population is lock-free. Concurrent misses may each populate the same key; the payloads are identical, so
 * a last-writer-wins race is harmless.
 */
public class SchemaResultCache
{
    private static final Logger logger = LoggerFactory.getLogger(SchemaResultCache.class);

    public static final SchemaResultCache instance = new SchemaResultCache();

    private static final boolean ENABLED = CassandraRelevantProperties.SCHEMA_RESULT_CACHE_ENABLED.getBoolean();

    private final AtomicReference<Generation> current = new AtomicReference<>(new Generation(Long.MIN_VALUE));

    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();

    public boolean enabled()
    {
        return ENABLED;
    }

    /**
     * Returns the cached entry for {@code key} at {@code epoch}, or null on a miss. A request at an epoch
     * different from the current generation rotates the cache to a fresh, empty generation before looking up.
     */
    public Entry get(long epoch, Key key)
    {
        Entry entry = generationFor(epoch).entries.get(key);
        if (entry == null)
            misses.increment();
        else
            hits.increment();
        return entry;
    }

    /** Stores {@code entry} for {@code key} at {@code epoch}, rotating the generation if the epoch changed. */
    public void put(long epoch, Key key, Entry entry)
    {
        generationFor(epoch).entries.put(key, entry);
    }

    private Generation generationFor(long epoch)
    {
        // Rapid successive schema changes may rotate the generation more than once; a late reader at an older
        // epoch can briefly rotate it backward. This only discards a few entries (a re-populate), never serves
        // stale bytes, so it is a minor cache-warmth thrash, not a correctness concern.
        Generation gen = current.get();
        while (gen.epoch != epoch)
        {
            Generation rotated = new Generation(epoch);
            if (current.compareAndSet(gen, rotated))
            {
                if (logger.isDebugEnabled())
                    logger.debug("Schema result cache rotated from epoch {} to {}", gen.epoch, epoch);
                return rotated;
            }
            gen = current.get();
        }
        return gen;
    }

    public long hitCount()
    {
        return hits.sum();
    }

    public long missCount()
    {
        return misses.sum();
    }

    private static final class Generation
    {
        private final long epoch;
        private final ConcurrentHashMap<Key, Entry> entries = new ConcurrentHashMap<>();

        private Generation(long epoch)
        {
            this.epoch = epoch;
        }
    }

    /**
     * Identifies a cacheable schema read within an epoch. Only a plain wildcard {@code SELECT *} is cacheable
     * (see {@code SelectStatement.schemaCacheKey}), so every hit for a table has the same result shape and the
     * table alone is a sufficient key; no column-projection component is needed and no collision is possible.
     */
    public static final class Key
    {
        private final TableId tableId;

        public Key(TableId tableId)
        {
            this.tableId = tableId;
        }

        @Override
        public boolean equals(Object o)
        {
            return this == o || (o instanceof Key && tableId.equals(((Key) o).tableId));
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(tableId);
        }
    }

    /** A cached response: the serialized row payload plus the metadata template it was built with. */
    public static final class Entry
    {
        private final ResultSet.ResultMetadata metadata;
        private final byte[] rowBytes;
        private final int rowCount;

        public Entry(ResultSet.ResultMetadata metadata, byte[] rowBytes, int rowCount)
        {
            this.metadata = metadata;
            this.rowBytes = rowBytes;
            this.rowCount = rowCount;
        }

        public ResultSet.ResultMetadata metadata()
        {
            return metadata;
        }

        public byte[] rowBytes()
        {
            return rowBytes;
        }

        /**
         * The number of rows in the cached (complete) result. A cache hit may only be served to a request
         * whose page size can hold the whole result, so that a paged client is never handed an over-sized page.
         */
        public int rowCount()
        {
            return rowCount;
        }
    }
}
