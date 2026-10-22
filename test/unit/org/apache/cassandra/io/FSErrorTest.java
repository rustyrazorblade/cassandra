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

package org.apache.cassandra.io;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class FSErrorTest
{
    private static final IOException CAUSE = new IOException("cause");

    @Test
    public void testErrorWithoutPathHasNullPath()
    {
        assertNoPath(new FSWriteError(CAUSE), "FSWriteError in ", CAUSE.toString());
        assertNoPath(new FSWriteError("msg", CAUSE), "FSWriteError msg in ", "msg");
        assertNoPath(new FSReadError("msg", CAUSE), "FSReadError msg in ", "msg");

        FSError diskFull = new FSDiskFullWriteError("ks", 10);
        assertNull(diskFull.path);
        assertEquals("FSDiskFullWriteError in ", diskFull.toString());

        FSError noDisk = new FSNoDiskAvailableForWriteError("ks");
        assertNull(noDisk.path);
        assertEquals("FSNoDiskAvailableForWriteError in ", noDisk.toString());
    }

    @Test
    public void testErrorWithPath()
    {
        File file = new File("/some/dir/file");
        assertPath(new FSWriteError(CAUSE, file), "/some/dir/file", "FSWriteError in /some/dir/file");
        assertPath(new FSWriteError(CAUSE, file.toPath()), "/some/dir/file", "FSWriteError in /some/dir/file");
        assertPath(new FSWriteError(CAUSE, "relative"), "relative", "FSWriteError in relative");
        assertPath(new FSWriteError("msg", CAUSE, file), "/some/dir/file", "FSWriteError msg in /some/dir/file");
        assertPath(new FSReadError(CAUSE, file), "/some/dir/file", "FSReadError in /some/dir/file");
        assertPath(new FSReadError(CAUSE, file.toPath()), "/some/dir/file", "FSReadError in /some/dir/file");
        assertPath(new FSReadError("msg", CAUSE, "relative"), "relative", "FSReadError msg in relative");
    }

    private static void assertNoPath(FSError error, String expectedToString, String expectedMessage)
    {
        assertNull(error.path);
        assertEquals(expectedToString, error.toString());
        assertEquals(expectedMessage, error.getMessage());
    }

    private static void assertPath(FSError error, String expectedPath, String expectedToString)
    {
        assertEquals(expectedPath, error.path);
        assertEquals(expectedToString, error.toString());
    }
}
