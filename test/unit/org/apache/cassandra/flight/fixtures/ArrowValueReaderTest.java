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
package org.apache.cassandra.flight.fixtures;

import java.nio.ByteBuffer;
import java.util.List;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.flight.ArrowValueReader;

import static org.assertj.core.api.Assertions.assertThat;

/** Every fixture value read back from Arrow equals the value written, except a zero-length value that maps to null. */
public class ArrowValueReaderTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Test
    public void everyFixtureValueReadsBack()
    {
        try (BufferAllocator allocator = new RootAllocator())
        {
            int checked = 0;
            for (Fixtures.Built built : Fixtures.buildAll())
            {
                try (VectorSchemaRoot root = built.toRoot(allocator))
                {
                    for (int row = 0; row < built.rows.size(); row++)
                    {
                        List<ByteBuffer> expected = built.rows.get(row);
                        for (int col = 0; col < expected.size(); col++)
                        {
                            AbstractType<?> type = built.writerTypes.get(col);
                            ByteBuffer value = expected.get(col);
                            ByteBuffer actual = ArrowValueReader.read(root.getVector(col), row, type);
                            String what = built.source.name + " row " + row + " column " + root.getVector(col).getName();
                            if (value == null || (!value.hasRemaining() && actual == null))
                                assertThat(actual).as(what).isNull();
                            else
                                assertThat(actual.equals(value) ? "" : type.getString(actual))
                                .as(what + " bytes or text").isEqualTo(actual.equals(value) ? "" : type.getString(value));
                            checked++;
                        }
                    }
                }
            }
            assertThat(checked).isGreaterThan(200);
        }
    }
}
