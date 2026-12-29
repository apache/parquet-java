/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.parquet.cli;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

class RewriteCliTest extends CliTestBase {

  @Test
  void nullifiesOnlyTheRequestedColumns() throws Exception {
    Path input = getTempFolder().toPath().resolve("input.parquet");
    Path output = getTempFolder().toPath().resolve("output.parquet");
    MessageType schema = Types.buildMessage()
        .optional(INT32)
        .named("user_id")
        .optional(INT32)
        .named("score")
        .optional(INT32)
        .named("device_id")
        .named("events");
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(input))
        .withType(schema)
        .build()) {
      writer.write(
          groups.newGroup().append("user_id", 1).append("score", 42).append("device_id", 101));
      writer.write(
          groups.newGroup().append("user_id", 2).append("score", 67).append("device_id", 102));
    }

    CliResult result = cli(
        "rewrite",
        "-i",
        input.toString(),
        "-o",
        output.toString(),
        "--mask-mode",
        "nullify",
        "--mask-columns",
        "user_id,device_id");

    assertThat(result.exitCode()).as(result.output()).isZero();
    try (ParquetReader<Group> reader = ParquetReader.builder(
            new GroupReadSupport(), new org.apache.hadoop.fs.Path(output.toUri()))
        .build()) {
      for (int score : new int[] {42, 67}) {
        Group row = reader.read();
        assertThat(row).isNotNull();
        assertThat(row.getFieldRepetitionCount("user_id")).as("user_id").isZero();
        assertThat(row.getFieldRepetitionCount("device_id"))
            .as("device_id")
            .isZero();
        assertThat(row.getFieldRepetitionCount("score")).as("score").isOne();
        assertThat(row.getInteger("score", 0)).isEqualTo(score);
      }
      assertThat(reader.read()).isNull();
    }
  }
}
