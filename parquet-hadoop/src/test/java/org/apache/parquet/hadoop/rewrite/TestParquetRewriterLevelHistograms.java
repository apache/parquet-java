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

import static org.apache.parquet.column.Encoding.PLAIN;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.statistics.SizeStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TestParquetRewriterLevelHistograms {
  @TempDir
  private Path tempDir;

  @ParameterizedTest(name = "missing page = {0}, omit repetition levels = {1}")
  @CsvSource({"0, true", "1, true", "0, false", "1, false"})
  void pruneKeepsOnlyCompleteV2Histograms(int missingPage, boolean omitRepetition) throws IOException {
    Path input = tempDir.resolve("input.parquet");
    Path output = tempDir.resolve("output.parquet");
    writePages(input, missingPage, omitRepetition);

    RewriteOptions options = new RewriteOptions.Builder(
            new PlainParquetConfiguration(), new LocalInputFile(input), new LocalOutputFile(output))
        .prune(List.of("id"))
        .build();
    try (ParquetRewriter rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }

    LocalInputFile file = new LocalInputFile(output);
    try (ParquetFileReader reader = ParquetFileReader.open(file);
        var stream = file.newStream()) {
      var columns = reader.getFooter().getBlocks().get(0).getColumns();
      assertThat(columns)
          .extracting(column -> column.getPath().toDotString())
          .containsExactly("items.name");
      // Read the Thrift field directly to distinguish an absent histogram from an empty list.
      stream.seek(columns.get(0).getColumnIndexReference().getOffset());
      var index = Util.readColumnIndex(stream);
      assertThat(index.getNull_counts()).containsExactly(0L, 0L);
      if (omitRepetition) {
        assertThat(index.isSetRepetition_level_histograms()).isFalse();
        assertThat(index.getDefinition_level_histograms()).containsExactly(0L, 0L, 1L, 0L, 0L, 1L);
      } else {
        assertThat(index.isSetDefinition_level_histograms()).isFalse();
        assertThat(index.getRepetition_level_histograms()).containsExactly(1L, 0L, 1L, 0L);
      }
    }
    try (var rows = ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(output.toUri()))
        .build()) {
      for (String expected : List.of("x", "yz")) {
        assertThat(rows.read().getGroup("items", 0).getBinary("name", 0))
            .isEqualTo(Binary.fromString(expected));
      }
      assertThat(rows.read()).isNull();
    }
  }

  private static void writePages(Path input, int missingPage, boolean omitRepetition) throws IOException {
    var schema = Types.buildMessage()
        .required(INT32)
        .named("id")
        .repeatedGroup()
        .optional(BINARY)
        .named("name")
        .named("items")
        .named("survey");
    try (ParquetFileWriter writer = new ParquetFileWriter(
        new LocalOutputFile(input),
        schema,
        ParquetFileWriter.Mode.CREATE,
        ParquetWriter.DEFAULT_BLOCK_SIZE,
        ParquetWriter.MAX_PADDING_SIZE_DEFAULT,
        null,
        ParquetProperties.builder().build())) {
      writer.start();
      writer.startBlock(2);
      var id = schema.getColumns().get(0);
      writer.startColumn(id, 2, UNCOMPRESSED);
      var ids = Statistics.createStats(id.getPrimitiveType());
      ids.updateStats(101);
      ids.updateStats(102);
      writer.writeDataPageV2(
          2,
          0,
          2,
          BytesInput.empty(),
          BytesInput.empty(),
          PLAIN,
          BytesInput.concat(BytesInput.fromInt(101), BytesInput.fromInt(102)),
          false,
          8,
          ids);
      writer.endColumn();

      var name = schema.getColumns().get(1);
      writer.startColumn(name, 2, UNCOMPRESSED);
      for (int page = 0; page < 2; page++) {
        Binary value = Binary.fromString(page == 0 ? "x" : "yz");
        var stats = Statistics.createStats(name.getPrimitiveType());
        stats.updateStats(value);
        SizeStatistics sizes = new SizeStatistics(
            name.getPrimitiveType(),
            value.length(),
            page == missingPage && omitRepetition ? null : List.of(1L, 0L),
            page == missingPage && !omitRepetition ? null : List.of(0L, 0L, 1L));
        BytesInput data =
            BytesInput.concat(BytesInput.fromInt(value.length()), BytesInput.from(value.getBytes()));
        // Each page contains one row, with one value at repetition level 0 and definition level 2.
        writer.writeDataPageV2(
            1,
            0,
            1,
            BytesInput.from(new byte[] {2, 0}),
            BytesInput.from(new byte[] {2, 2}),
            PLAIN,
            data,
            false,
            (int) data.size(),
            stats,
            null,
            null,
            sizes,
            null,
            null);
      }
      writer.endColumn();
      writer.endBlock();
      writer.end(Map.of());
    }
  }
}
