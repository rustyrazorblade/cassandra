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

import java.util.HashSet;
import java.util.Set;

import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.Row;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end check of the epoch-keyed schema serialization cache over the native protocol: repeated reads
 * of {@code system_schema.tables} are served from the cache within an epoch, and a schema change (which bumps
 * the epoch) invalidates the cache so the next read reflects the new schema.
 */
public class SchemaResultCacheDDLTest extends CQLTester
{
    @BeforeClass
    public static void setUp() throws Exception
    {
        requireNetwork();
    }

    private Set<String> tableNames()
    {
        Set<String> names = new HashSet<>();
        for (Row row : executeNetWithoutPaging("SELECT * FROM system_schema.tables"))
            names.add(row.getString("keyspace_name") + '.' + row.getString("table_name"));
        return names;
    }

    @Test
    public void cacheServesWithinEpochAndInvalidatesOnSchemaChange() throws Throwable
    {
        // A fresh table that does not exist yet in the schema.
        String ks = keyspace();
        createTable("CREATE TABLE %s (id int PRIMARY KEY)"); // ensures the keyspace exists and is populated
        String seenTable = ks + '.' + currentTable();

        // First read populates the cache for this epoch; the new table is visible.
        assertTrue(tableNames().contains(seenTable));

        // A repeated identical read at the same epoch must be served from the cache.
        long hitsBefore = SchemaResultCache.instance.hitCount();
        tableNames();
        assertTrue("repeated schema read should hit the cache",
                   SchemaResultCache.instance.hitCount() > hitsBefore);

        // A schema change bumps the epoch; the cached bytes for the old epoch must not be served.
        String freshTable = createTableName();
        assertFalse("table does not exist before creation", tableNames().contains(ks + '.' + freshTable));
        schemaChange(String.format("CREATE TABLE %s.%s (id int PRIMARY KEY)", ks, freshTable));

        // After the epoch bump the read must reflect the new schema (no stale cache hit).
        assertTrue("schema change must invalidate the cache", tableNames().contains(ks + '.' + freshTable));
    }

    /**
     * Only a plain wildcard {@code SELECT *} is cacheable, so the cache key needs no column-shape component and
     * two differently-shaped reads can never collide. Reordered projections, {@code SELECT JSON *}, scalar and
     * writetime selectors, and DISTINCT must all be ineligible: a repeated read of each never produces a cache
     * hit, and a {@code SELECT JSON *} is never served the plain-row bytes of a prior {@code SELECT *}.
     */
    @Test
    public void ineligibleResultShapesAreNeverCached() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY)");

        // A plain wildcard read is eligible and populates the cache for this epoch.
        tableNames();

        // A JSON wildcard read shares the (old) wildcard ColumnFilter but a different result shape; it must not
        // be served the cached plain rows. The JSON result is a single "[json]" column.
        com.datastax.driver.core.ResultSet json = executeNetWithoutPaging("SELECT JSON * FROM system_schema.tables");
        ColumnDefinitions defs = json.getColumnDefinitions();
        assertEquals("SELECT JSON * must not be served cached plain-row bytes", 1, defs.size());
        assertEquals("[json]", defs.getName(0));

        // Each differently-shaped read must be ineligible: repeating it produces no cache hit.
        assertNeverCached("SELECT JSON * FROM system_schema.tables");
        assertNeverCached("SELECT keyspace_name, table_name FROM system_schema.tables");
        assertNeverCached("SELECT table_name, keyspace_name FROM system_schema.tables");
        assertNeverCached("SELECT DISTINCT keyspace_name FROM system_schema.tables");
        assertNeverCached("SELECT keyspace_name, writetime(comment) FROM system_schema.tables");
    }

    private void assertNeverCached(String query)
    {
        long before = SchemaResultCache.instance.hitCount();
        executeNetWithoutPaging(query);
        executeNetWithoutPaging(query);
        assertEquals("ineligible query must never be cached: " + query,
                     before, SchemaResultCache.instance.hitCount());
    }
}
