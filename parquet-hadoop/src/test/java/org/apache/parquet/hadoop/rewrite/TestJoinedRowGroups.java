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
package org.apache.parquet.hadoop.rewrite;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.IndexCache;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestJoinedRowGroups {
  @TempDir
  private java.nio.file.Path tempDir;

  @ParameterizedTest
  @EnumSource(IndexCache.CacheStrategy.class)
  void readsAllGroupsFromTheLastJoinFile(IndexCache.CacheStrategy strategy) throws IOException {
    checkJoin(
        strategy,
        List.of(write("left1", "id", 1), write("left2", "id", 2, 3)),
        List.of(write("right", "value", 10, 20, 30)));
  }

  @ParameterizedTest
  @EnumSource(IndexCache.CacheStrategy.class)
  void advancesOncePerGroupAcrossJoinFiles(IndexCache.CacheStrategy strategy) throws IOException {
    checkJoin(
        strategy,
        List.of(write("left", "id", 1, 2, 3)),
        List.of(write("right1", "value", 10, 20), write("right2", "value", 30)));
  }

  @ParameterizedTest
  @EnumSource(IndexCache.CacheStrategy.class)
  void skipsJoinFilesWithoutRowGroups(IndexCache.CacheStrategy strategy) throws IOException {
    checkJoin(
        strategy,
        List.of(write("left", "id", 1, 2, 3)),
        List.of(write("empty", "value"), write("right", "value", 10, 20, 30)));
  }

  private void checkJoin(IndexCache.CacheStrategy strategy, List<Path> left, List<Path> right) throws IOException {
    Path output = new Path(tempDir.resolve("joined.parquet").toUri());
    RewriteOptions options = new RewriteOptions.Builder(new Configuration(), left, right, output)
        .indexCacheStrategy(strategy)
        .build();
    try (ParquetRewriter rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), output).build()) {
      for (int id = 1; id <= 3; id++) {
        Group row = reader.read();
        assertThat(row.getInteger("id", 0)).isEqualTo(id);
        assertThat(row.getInteger("value", 0)).isEqualTo(id * 10);
      }
      assertThat(reader.read()).isNull();
    }
  }

  private Path write(String fileName, String column, int... values) throws IOException {
    Path path = new Path(tempDir.resolve(fileName + ".parquet").toUri());
    MessageType schema = Types.buildMessage().required(INT32).named(column).named("test");
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withRowGroupRowCountLimit(1)
        .build()) {
      for (int value : values) {
        writer.write(groups.newGroup().append(column, value));
      }
    }
    return path;
  }
}
