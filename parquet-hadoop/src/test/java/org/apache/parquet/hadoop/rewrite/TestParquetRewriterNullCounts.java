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

import static org.apache.parquet.hadoop.metadata.CompressionCodecName.GZIP;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestParquetRewriterNullCounts {
  @TempDir
  private Path tempDir;

  @ParameterizedTest
  @EnumSource(WriterVersion.class)
  void recompressWithoutPageNullCounts(WriterVersion version) throws IOException {
    LocalInputFile input = fileWithoutPageNullCounts(version);
    try (var reader = ParquetFileReader.open(input)) {
      var column = reader.getFooter().getBlocks().get(0).getColumns().get(0);
      var index = reader.readColumnIndex(column);
      assertThat(index.getNullPages()).containsExactly(false, true, false);
      assertThat(index.getNullCounts()).isNull();
    }

    Path output = tempDir.resolve("output.parquet");
    var options = new RewriteOptions.Builder(new PlainParquetConfiguration(), input, new LocalOutputFile(output))
        .transform(GZIP)
        .build();
    try (var rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }

    try (var reader = ParquetFileReader.open(new LocalInputFile(output))) {
      var column = reader.getFooter().getBlocks().get(0).getColumns().get(0);
      assertThat(column.getCodec()).isEqualTo(GZIP);
      assertThat(column.getValueCount()).isEqualTo(6);
      assertThat(column.getStatistics().getNumNulls()).isEqualTo(3);
      assertThat(column.getStatistics().genericGetMin()).isEqualTo(3);
      assertThat(column.getStatistics().genericGetMax()).isEqualTo(21);
    }
    try (var reader = ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(output.toUri()))
        .build()) {
      assertThat(reader.read().getInteger("value", 0)).isEqualTo(3);
      for (int i = 0; i < 3; i++) {
        assertThat(reader.read().getFieldRepetitionCount("value")).isZero();
      }
      assertThat(reader.read().getInteger("value", 0)).isEqualTo(12);
      assertThat(reader.read().getInteger("value", 0)).isEqualTo(21);
      assertThat(reader.read()).isNull();
    }
  }

  private LocalInputFile fileWithoutPageNullCounts(WriterVersion version) throws IOException {
    MessageType schema = MessageTypeParser.parseMessageType("message example { optional int32 value; }");
    var groups = new SimpleGroupFactory(schema);
    Path source = tempDir.resolve("source.parquet");
    try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(source))
        .withType(schema)
        .withWriterVersion(version)
        .withPageRowCountLimit(2)
        .withMinRowCountForPageSizeCheck(1)
        .build()) {
      writer.write(groups.newGroup().append("value", 3));
      writer.write(groups.newGroup());
      writer.write(groups.newGroup());
      writer.write(groups.newGroup());
      writer.write(groups.newGroup().append("value", 12));
      writer.write(groups.newGroup().append("value", 21));
    }

    // Copy the original pages and omit only the optional null_counts list from the index.
    var file = new LocalInputFile(source);
    Path input = tempDir.resolve("input.parquet");
    try (var reader = ParquetFileReader.open(file);
        var stream = file.newStream();
        var writer = new ParquetFileWriter(
            new LocalOutputFile(input),
            schema,
            ParquetFileWriter.Mode.CREATE,
            ParquetWriter.DEFAULT_BLOCK_SIZE,
            0,
            null,
            ParquetProperties.builder().build())) {
      var block = reader.getFooter().getBlocks().get(0);
      var column = block.getColumns().get(0);
      var index = reader.readColumnIndex(column);
      var thriftIndex = ParquetMetadataConverter.toParquetColumnIndex(column.getPrimitiveType(), index);
      thriftIndex.unsetNull_counts();
      var withoutCounts = ParquetMetadataConverter.fromParquetColumnIndex(column.getPrimitiveType(), thriftIndex);
      writer.start();
      writer.startBlock(block.getRowCount());
      writer.appendColumnChunk(
          schema.getColumns().get(0), stream, column, null, withoutCounts, reader.readOffsetIndex(column));
      writer.endBlock();
      writer.end(Map.of());
    }
    return new LocalInputFile(input);
  }
}
