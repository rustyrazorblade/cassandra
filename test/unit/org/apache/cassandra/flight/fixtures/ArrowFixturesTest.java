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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compare.VectorEqualsVisitor;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fails when the checked-in golden fixtures no longer match what the mapping code produces.  The type
 * mapping is frozen for contract v1, so a failure here means the mapping drifted (a contract break), or
 * the fixtures must be regenerated with {@link Fixtures#main} as part of a new contract version.
 */
public class ArrowFixturesTest
{
    private BufferAllocator allocator;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Before
    public void setup()
    {
        allocator = new RootAllocator();
    }

    @After
    public void teardown()
    {
        allocator.close();
    }

    @Test
    public void everyFixtureMatchesTheMappingCode() throws IOException
    {
        Path directory = Path.of(Fixtures.DIRECTORY);
        for (Fixtures.Built built : Fixtures.buildAll())
        {
            String name = built.source.name;
            String cql = Files.readString(directory.resolve(name + ".cql"), StandardCharsets.UTF_8);
            assertThat(cql).as(name + ".cql").isEqualTo(built.cql);

            try (ArrowFileReader reader = new ArrowFileReader(Files.newByteChannel(directory.resolve(name + ".arrow")), allocator);
                 VectorSchemaRoot expected = built.toRoot(allocator))
            {
                VectorSchemaRoot actual = reader.getVectorSchemaRoot();
                assertThat(actual.getSchema()).as(name + " schema").isEqualTo(expected.getSchema());
                assertThat(reader.loadNextBatch()).as(name + " has a batch").isTrue();
                assertThat(actual.getRowCount()).as(name + " rows").isEqualTo(expected.getRowCount());
                for (int i = 0; i < expected.getFieldVectors().size(); i++)
                {
                    FieldVector e = expected.getVector(i);
                    FieldVector a = actual.getVector(i);
                    assertThat(VectorEqualsVisitor.vectorEquals(e, a)).as(name + " column " + e.getName()).isTrue();
                }
                assertThat(reader.loadNextBatch()).as(name + " has one batch").isFalse();
            }
        }
    }

    @Test
    public void noStaleFixtureFiles() throws IOException
    {
        Set<String> expected = new TreeSet<>();
        for (FixtureCase c : FixtureCases.all())
        {
            expected.add(c.name + ".cql");
            expected.add(c.name + ".arrow");
        }
        try (Stream<Path> files = Files.list(Path.of(Fixtures.DIRECTORY)))
        {
            Set<String> actual = files.map(p -> p.getFileName().toString()).collect(Collectors.toCollection(TreeSet::new));
            assertThat(actual).isEqualTo(expected);
        }
    }

    @Test
    public void fixturesCoverEveryMappedType()
    {
        String all = Fixtures.buildAll().stream().map(b -> b.source.table).collect(Collectors.joining(" "));
        for (String type : new String[]{ "ascii", "text", "varchar", "tinyint", "smallint", " int", "bigint", "counter",
                                         "varint", "decimal", "float", "double", "boolean", "blob", "uuid", "timeuuid",
                                         "inet", "date", "time", "timestamp", "duration", "list<", "set<", "map<",
                                         "tuple<", "frozen<address>", "vector<", "static" })
            assertThat(all).as(type).contains(type);
    }
}
