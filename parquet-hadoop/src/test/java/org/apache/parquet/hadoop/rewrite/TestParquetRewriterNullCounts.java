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
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestParquetRewriterNullCounts {
  private static final MessageType SCHEMA =
      MessageTypeParser.parseMessageType("message example { optional int32 value; }");

  @TempDir
  private Path tempDir;

  @ParameterizedTest
  @EnumSource(WriterVersion.class)
  void recompressWithoutPageNullCounts(WriterVersion version) throws IOException {
    LocalInputFile input = withoutPageNullCounts(writeSource(version));
    try (var reader = ParquetFileReader.open(input)) {
      var column = reader.getFooter().getBlocks().get(0).getColumns().get(0);
      var index = reader.readColumnIndex(column);
      assertThat(index.getNullPages()).containsExactly(false, true, false);
      assertThat(index.getNullCounts()).isNull();
    }

    checkRecompressed(input);
  }

  @ParameterizedTest
  @EnumSource(
      value = CompressionCodecName.class,
      names = {"UNCOMPRESSED", "GZIP"})
  void rewriteUncompressedV2PageWithoutNullCounts(CompressionCodecName codec) throws IOException {
    Path source = tempDir.resolve("source.parquet");
    try (var writer = newWriter(source)) {
      writer.start();
      writer.startBlock(1);
      writer.startColumn(SCHEMA.getColumns().get(0), 1, codec);
      var stats = org.apache.parquet.column.statistics.Statistics.createStats(SCHEMA.getType(0));
      stats.updateStats(7);
      // A V2 page may store raw values even in a compressed column.
      BytesInput onePresentValue = BytesInput.from(new byte[] {2, 1});
      writer.writeDataPageV2(
          1,
          0,
          1,
          BytesInput.empty(),
          onePresentValue,
          Encoding.PLAIN,
          BytesInput.fromInt(7),
          false,
          Integer.BYTES,
          stats);
      writer.endColumn();
      writer.endBlock();
      writer.end(Map.of());
    }

    Path output = rewriteWithGzip(withoutPageNullCounts(new LocalInputFile(source)));
    try (var reader = ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(output.toUri()))
        .build()) {
      assertThat(reader.read().getInteger("value", 0)).isEqualTo(7);
      assertThat(reader.read()).isNull();
    }
  }

  @ParameterizedTest
  @EnumSource(WriterVersion.class)
  void recompressWithoutFirstPageHeaderNullCount(WriterVersion version) throws IOException {
    checkRecompressed(fileWithPageHeaders(version));
  }

  private Path rewriteWithGzip(LocalInputFile input) throws IOException {
    Path output = tempDir.resolve("output.parquet");
    var options = new RewriteOptions.Builder(new PlainParquetConfiguration(), input, new LocalOutputFile(output))
        .transform(GZIP)
        .build();
    try (var rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }
    return output;
  }

  private void checkRecompressed(LocalInputFile input) throws IOException {
    Path output = rewriteWithGzip(input);
    try (var reader = ParquetFileReader.open(new LocalInputFile(output))) {
      var column = reader.getFooter().getBlocks().get(0).getColumns().get(0);
      assertThat(column.getCodec()).isEqualTo(GZIP);
      assertThat(column.getValueCount()).isEqualTo(6);
      assertThat(column.getStatistics().getNumNulls()).isEqualTo(3);
      assertThat(column.getStatistics().genericGetMin()).isEqualTo(3);
      assertThat(column.getStatistics().genericGetMax()).isEqualTo(21);
      assertThat(reader.readColumnIndex(column)).isNull();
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

  private LocalInputFile writeSource(WriterVersion version) throws IOException {
    var groups = new SimpleGroupFactory(SCHEMA);
    Path source = tempDir.resolve("source.parquet");
    try (var writer = ExampleParquetWriter.builder(new LocalOutputFile(source))
        .withType(SCHEMA)
        .withCompressionCodec(UNCOMPRESSED)
        .withDictionaryEncoding(false)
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

    return new LocalInputFile(source);
  }

  private LocalInputFile withoutPageNullCounts(LocalInputFile file) throws IOException {
    // Copy the original pages and omit only the optional null_counts list from the index.
    Path input = tempDir.resolve("input.parquet");
    try (var reader = ParquetFileReader.open(file);
        var stream = file.newStream();
        var writer = newWriter(input)) {
      var block = reader.getFooter().getBlocks().get(0);
      var column = block.getColumns().get(0);
      var index = reader.readColumnIndex(column);
      var thriftIndex = ParquetMetadataConverter.toParquetColumnIndex(column.getPrimitiveType(), index);
      thriftIndex.unsetNull_counts();
      var withoutCounts = ParquetMetadataConverter.fromParquetColumnIndex(column.getPrimitiveType(), thriftIndex);
      writer.start();
      writer.startBlock(block.getRowCount());
      writer.appendColumnChunk(
          SCHEMA.getColumns().get(0), stream, column, null, withoutCounts, reader.readOffsetIndex(column));
      writer.endBlock();
      writer.end(Map.of());
    }
    return new LocalInputFile(input);
  }

  private ParquetFileWriter newWriter(Path input) throws IOException {
    return new ParquetFileWriter(
        new LocalOutputFile(input),
        SCHEMA,
        ParquetFileWriter.Mode.CREATE,
        ParquetWriter.DEFAULT_BLOCK_SIZE,
        0,
        null,
        ParquetProperties.builder().build());
  }

  private LocalInputFile fileWithPageHeaders(WriterVersion version) throws IOException {
    // Move the statistics to the page headers, as in files written without a column index.
    var file = writeSource(version);
    Path pages = tempDir.resolve("pages");
    Path input = tempDir.resolve("input.parquet");
    try (var reader = ParquetFileReader.open(file);
        var stream = file.newStream()) {
      var block = reader.getFooter().getBlocks().get(0);
      var column = block.getColumns().get(0);
      var index = reader.readColumnIndex(column);
      stream.seek(column.getFirstDataPageOffset());
      try (var out = Files.newOutputStream(pages)) {
        for (int i = 0; i < index.getNullPages().size(); i++) {
          var page = Util.readPageHeader(stream);
          var stats = new Statistics();
          if (!index.getNullPages().get(i)) {
            stats.setMin_value(index.getMinValues().get(i));
            stats.setMax_value(index.getMaxValues().get(i));
          }
          if (i != 0) {
            stats.setNull_count(index.getNullCounts().get(i));
          }
          if (page.isSetData_page_header()) {
            page.getData_page_header().setStatistics(stats);
          } else {
            page.getData_page_header_v2().setStatistics(stats);
          }
          Util.writePageHeader(page, out);
          out.write(stream.readNBytes(page.getCompressed_page_size()));
        }
      }
      long size = Files.size(pages);
      var withHeaders = ColumnChunkMetaData.get(
          column.getPath(),
          column.getPrimitiveType(),
          column.getCodec(),
          column.getEncodingStats(),
          column.getEncodings(),
          column.getStatistics(),
          0,
          0,
          column.getValueCount(),
          size,
          size);
      try (var from = new LocalInputFile(pages).newStream();
          var writer = newWriter(input)) {
        writer.start();
        writer.startBlock(block.getRowCount());
        writer.appendColumnChunk(SCHEMA.getColumns().get(0), from, withHeaders, null, null, null);
        writer.endBlock();
        writer.end(Map.of());
      }
    }
    return new LocalInputFile(input);
  }
}
