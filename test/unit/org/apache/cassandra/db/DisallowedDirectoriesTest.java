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

package org.apache.cassandra.db;

import java.nio.file.Path;
import java.util.Set;

import com.google.common.collect.ImmutableSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class DisallowedDirectoriesTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testToJmxLeavesOutFileWithoutPath()
    {
        File dir = new File("/some/dir");
        Set<java.io.File> jmx = DisallowedDirectories.toJmx(ImmutableSet.of(dir, new File((Path) null)));
        assertEquals(ImmutableSet.of(dir.toPath().toFile()), jmx); // checkstyle: permit this invocation
    }

    @Test
    public void testFileWithoutPathStaysDisallowed()
    {
        DisallowedDirectories.clearUnwritableUnsafe();
        File noPath = new File((Path) null);
        int version = DisallowedDirectories.getDirectoriesVersion();

        assertEquals(noPath, DisallowedDirectories.maybeMarkUnwritable(noPath));
        assertNull(DisallowedDirectories.maybeMarkUnwritable(noPath));

        // The internal set keeps it and the version moves on, so disk boundaries still refresh.
        assertTrue(DisallowedDirectories.isUnwritable(noPath));
        assertEquals(version + 1, DisallowedDirectories.getDirectoriesVersion());

        // The JMX view leaves it out and does not fail.
        DisallowedDirectoriesMBean mbean = DisallowedDirectories.instance;
        assertTrue(mbean.getUnwritableDirectories().isEmpty());

        DisallowedDirectories.clearUnwritableUnsafe();
    }
}
