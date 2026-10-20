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

import java.util.List;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.flight.FlightSqlContract.PARTIAL_STATE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class BulkReadStatementTest
{
    private static TableMetadata sales;
    private static TableMetadata random;

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.clientInitialization();
        sales = CreateTableStatement.parse("CREATE TABLE shop.sales (id int, c int, country text, amount int, price double, "
                                           + "tags set<text>, attrs map<text, int>, items list<int>, fl frozen<list<int>>, "
                                           + "st text static, du duration, PRIMARY KEY (id, c))", "shop")
                                    .partitioner(Murmur3Partitioner.instance).build();
        random = CreateTableStatement.parse("CREATE TABLE shop.random (id int PRIMARY KEY, v int)", "shop")
                                     .partitioner(RandomPartitioner.instance).build();
    }

    private static BulkReadStatement analyze(String sql)
    {
        return BulkReadStatement.analyze(sql, BulkReadStatement.parse(sql), (ks, t) -> {
            if (!ks.equals("shop"))
                return null;
            return t.equals("sales") ? sales : t.equals("random") ? random : null;
        });
    }

    private static final String RANGE = " WHERE token(\"id\") > ? AND token(\"id\") <= ?";

    @Test
    public void guideExampleStatement()
    {
        BulkReadStatement s = analyze("SELECT \"country\", \"amount\" FROM \"shop\".\"sales\" "
                                      + "WHERE token(\"id\") > ? AND token(\"id\") <= ? AND \"country\" = ? AND \"amount\" > ?");
        assertThat(s.outputs).extracting(o -> o.name).containsExactly("country", "amount");
        assertThat(s.filters).hasSize(2);
        Schema params = s.parameterSchema();
        assertThat(params.getFields()).extracting(Field::getName).containsExactly("range_start", "range_end", "country", "amount");
        assertThat(params.getFields()).extracting(Field::getType)
                                      .containsExactly(new ArrowType.Int(64, true), new ArrowType.Int(64, true),
                                                       ArrowType.Utf8.INSTANCE, new ArrowType.Int(32, true));
        assertThat(s.parameters).extracting(p -> p.role)
                                .containsExactly(BulkReadStatement.ParameterRole.RANGE_START, BulkReadStatement.ParameterRole.RANGE_END,
                                                 BulkReadStatement.ParameterRole.FILTER, BulkReadStatement.ParameterRole.FILTER);
        assertThat(s.resultSchema().getFields().get(0).getMetadata()).containsEntry(FlightSqlContract.COLUMN_KIND, "regular");
    }

    @Test
    public void wildcardSelectsEveryColumnInSelectOrder()
    {
        BulkReadStatement s = analyze("SELECT * FROM shop.sales" + RANGE);
        assertThat(s.outputs).extracting(o -> o.name).startsWith("id", "c");
        assertThat(s.outputs).hasSize(sales.columns().size());
    }

    @Test
    public void tokenWritetimeTtlAndLimits()
    {
        BulkReadStatement s = analyze("SELECT token(\"id\"), \"amount\", WRITETIME(\"amount\"), TTL(\"items\") AS t FROM shop.sales"
                                      + RANGE + " PER PARTITION LIMIT ? LIMIT ?");
        assertThat(s.outputs).extracting(o -> o.kind)
                             .containsExactly(BulkReadStatement.OutputKind.TOKEN, BulkReadStatement.OutputKind.COLUMN,
                                              BulkReadStatement.OutputKind.WRITETIME, BulkReadStatement.OutputKind.TTL);
        Schema schema = s.resultSchema();
        assertThat(schema.getFields().get(0).isNullable()).isFalse();
        assertThat(schema.getFields().get(3).getName()).isEqualTo("t");
        assertThat(schema.getFields().get(3).getType()).isEqualTo(ArrowType.List.INSTANCE);
        assertThat(s.parameterSchema().getFields()).extracting(Field::getName)
                                                   .containsExactly("range_start", "range_end", "per_partition_limit", "limit");
    }

    @Test
    public void analyticsFilters()
    {
        BulkReadStatement s = analyze("SELECT \"id\" FROM shop.sales" + RANGE
                                      + " AND \"attrs\"[?] = ? AND \"tags\" CONTAINS ? AND \"attrs\" CONTAINS KEY ? AND \"c\" IN (?, ?)"
                                      + " AND \"st\" = ? ALLOW FILTERING");
        assertThat(s.filters).hasSize(5);
        assertThat(s.parameterSchema().getFields()).extracting(Field::getType)
                                                   .containsExactly(new ArrowType.Int(64, true), new ArrowType.Int(64, true),
                                                                    ArrowType.Utf8.INSTANCE, new ArrowType.Int(32, true),
                                                                    ArrowType.Utf8.INSTANCE, ArrowType.Utf8.INSTANCE,
                                                                    new ArrowType.Int(32, true), new ArrowType.Int(32, true),
                                                                    ArrowType.Utf8.INSTANCE);
    }

    @Test
    public void partialAggregates()
    {
        BulkReadStatement s = analyze("SELECT \"country\", count(*) AS n, sum(\"amount\") AS s, min(\"amount\") AS lo, "
                                      + "max(\"amount\") AS hi, avg(\"amount\") AS a FROM \"shop\".\"sales\"" + RANGE
                                      + " GROUP BY \"country\"");
        assertThat(s.isAggregate()).isTrue();
        assertThat(s.groupBy).extracting(c -> c.name.toString()).containsExactly("country");
        List<Field> fields = s.resultSchema().getFields();
        assertThat(fields).extracting(Field::getName).containsExactly("country", "n", "s", "lo", "hi", "a_sum", "a_count");
        assertThat(fields.get(1).getMetadata()).containsEntry(PARTIAL_STATE, "count");
        assertThat(fields.get(2).getType()).isEqualTo(new ArrowType.Decimal(38, 0, 128));
        assertThat(fields.get(6).getMetadata()).containsEntry(PARTIAL_STATE, "avg_count");

        BulkReadStatement global = analyze("SELECT count(\"amount\") AS n, sum(\"price\") AS s FROM shop.sales" + RANGE);
        assertThat(global.groupBy).isEmpty();
        assertThat(global.resultSchema().getFields().get(1).getType()).isEqualTo(new ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE));
    }

    @Test
    public void unsupportedStatementsAreRejectedAtPrepare()
    {
        String[] rejected = {
        "SELECT \"amount\" FROM shop.sales" + RANGE + " AND (\"amount\" = 1 OR \"amount\" = 2)",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " OR \"amount\" = 1",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " ORDER BY \"c\" DESC",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " AND expr(idx, 'q')",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " AND \"amount\" != ?",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " AND \"amount\" NOT IN (1)",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " AND \"country\" LIKE 'a%'",
        "SELECT \"amount\" FROM shop.sales" + RANGE + " AND \"du\" > ?",
        "SELECT \"amount\" FROM shop.sales WHERE token(\"id\") > ?",
        "SELECT \"amount\" FROM shop.sales WHERE token(\"id\") >= ? AND token(\"id\") <= ?",
        "SELECT \"amount\" FROM shop.sales WHERE token(\"c\") > ? AND token(\"c\") <= ?",
        "SELECT \"amount\" FROM shop.missing" + RANGE,
        "SELECT \"amount\" FROM sales" + RANGE,
        "SELECT \"v\" FROM shop.random" + RANGE,
        "SELECT DISTINCT \"id\" FROM shop.sales" + RANGE,
        "SELECT JSON \"amount\" FROM shop.sales" + RANGE,
        "SELECT \"amount\" + 1 FROM shop.sales" + RANGE,
        "SELECT count(*) FROM shop.sales" + RANGE,
        "SELECT \"country\", count(*) AS n FROM shop.sales" + RANGE,
        "SELECT \"amount\", count(*) AS n FROM shop.sales" + RANGE + " GROUP BY \"country\"",
        "SELECT sum(\"country\") AS s FROM shop.sales" + RANGE,
        "SELECT MAXWRITETIME(\"amount\") FROM shop.sales" + RANGE,
        "SELECT \"amount\" FROM shop.sales" + RANGE + " GROUP BY \"country\"",
        "INSERT INTO shop.sales (id, c) VALUES (1, 1)",
        };
        for (String sql : rejected)
            assertThatThrownBy(() -> analyze(sql)).as(sql)
                                                  .isInstanceOf(BulkReadException.class)
                                                  .extracting(e -> ((BulkReadException) e).reason)
                                                  .isEqualTo(FlightErrorReason.UNSUPPORTED);
    }
}
