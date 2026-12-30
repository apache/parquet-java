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
package org.apache.parquet.cli.commands;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.Version;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public class CheckParquet251CommandTest extends ParquetFileTest {
  @Test
  public void testCheckParquet251Command() throws IOException {
    File file = parquetFile();
    CheckParquet251Command command = new CheckParquet251Command(createLogger());
    command.files = Arrays.asList(file.getAbsolutePath());
    command.setConf(new Configuration());
    assertThat(command.run()).isZero();
  }

  @ParameterizedTest
  @EnumSource(WriterVersion.class)
  void acceptsMissingPageNullCount(WriterVersion version) throws IOException {
    Path path = randomParquetFile().toPath();
    MessageType schema = Types.buildMessage()
        .optional(PrimitiveTypeName.BINARY)
        .named("value")
        .named("record");
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
        .withType(schema)
        .withWriterVersion(version)
        .withStatisticsEnabled(false)
        .build()) {
      writer.write(groups.newGroup().append("value", "present"));
      writer.write(groups.newGroup());
    }

    // Modern writers bypass the command's legacy created_by check.
    CheckParquet251Command command = new CheckParquet251Command(createLogger());
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(path));
        PageReadStore pages = reader.readNextRowGroup()) {
      assertThatCode(() -> command.new PageStatsValidator().validate(schema.getColumns(), pages))
          .doesNotThrowAnyException();
    }
  }

  @Test
  void acceptsMissingAndMatchingNullCounts() {
    var type = Types.optional(PrimitiveTypeName.BINARY).named("value");
    var converter = new ParquetMetadataConverter();
    var header = new Statistics();

    CheckParquet251Command.validateNullCount(
        converter.fromParquetStatistics(Version.FULL_VERSION, header, type), 1);

    header.setNull_count(1);
    CheckParquet251Command.validateNullCount(
        converter.fromParquetStatistics(Version.FULL_VERSION, header, type), 1);
  }

  @ParameterizedTest
  @ValueSource(longs = {0, -1})
  void rejectsIncorrectNullCounts(long count) {
    var type = Types.optional(PrimitiveTypeName.BINARY).named("value");
    var converter = new ParquetMetadataConverter();
    var header = new Statistics();
    header.setNull_count(count);
    assertThatThrownBy(() -> CheckParquet251Command.validateNullCount(
            converter.fromParquetStatistics(Version.FULL_VERSION, header, type), 1))
        .isInstanceOf(CheckParquet251Command.BadStatsException.class)
        .hasMessage("Number of nulls doesn't match.");
  }
}
