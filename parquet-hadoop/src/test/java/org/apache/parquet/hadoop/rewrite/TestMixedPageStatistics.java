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

import static org.apache.parquet.format.Encoding.PLAIN;
import static org.apache.parquet.format.Encoding.RLE;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.GZIP;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TestMixedPageStatistics {
  private static final MessageType SCHEMA =
      MessageTypeParser.parseMessageType("message example { required int32 value; }");

  @TempDir
  private Path tempDir;

  private enum PageStats {
    FULL,
    ABSENT,
    NULL_COUNT_ONLY
  }

  // Leave the V2 flag unset (default true) or mark both pages explicitly uncompressed.
  @ParameterizedTest
  @CsvSource({
    "DATA_PAGE, FULL, ABSENT,",
    "DATA_PAGE, ABSENT, FULL,",
    "DATA_PAGE_V2, FULL, ABSENT,",
    "DATA_PAGE_V2, ABSENT, FULL,",
    "DATA_PAGE_V2, FULL, ABSENT, false",
    "DATA_PAGE_V2, ABSENT, FULL, false",
    "DATA_PAGE, NULL_COUNT_ONLY, FULL,",
    "DATA_PAGE_V2, FULL, NULL_COUNT_ONLY, false"
  })
  void rewriteWhenOnlyOnePageHasBounds(
      PageType type, PageStats firstStats, PageStats secondStats, Boolean isCompressed) throws IOException {
    Path pages = tempDir.resolve("pages");
    try (var out = Files.newOutputStream(pages)) {
      writePage(out, type, 7, firstStats, isCompressed);
      writePage(out, type, 11, secondStats, isCompressed);
    }

    Path input = tempDir.resolve("input.parquet");
    var column = SCHEMA.getColumns().get(0);
    var stats = org.apache.parquet.column.statistics.Statistics.createStats(column.getPrimitiveType());
    stats.updateStats(7);
    stats.updateStats(11);
    long size = Files.size(pages);
    var chunk = ColumnChunkMetaData.get(
        ColumnPath.get("value"),
        column.getPrimitiveType(),
        UNCOMPRESSED,
        null,
        Set.of(Encoding.PLAIN),
        stats,
        0,
        0,
        2,
        size,
        size);
    try (var stream = new LocalInputFile(pages).newStream();
        var writer = new ParquetFileWriter(
            new LocalOutputFile(input),
            SCHEMA,
            ParquetFileWriter.Mode.CREATE,
            ParquetWriter.DEFAULT_BLOCK_SIZE,
            0,
            null,
            ParquetProperties.builder().build())) {
      writer.start();
      writer.startBlock(2);
      writer.appendColumnChunk(column, stream, chunk, null, null, null);
      writer.endBlock();
      writer.end(Map.of());
    }

    Path output = tempDir.resolve("output.parquet");
    var options = new RewriteOptions.Builder(
            new PlainParquetConfiguration(), new LocalInputFile(input), new LocalOutputFile(output))
        .transform(GZIP)
        .build();
    try (var rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }

    try (var reader = ParquetFileReader.open(new LocalInputFile(output))) {
      var result = reader.getFooter().getBlocks().get(0).getColumns().get(0);
      assertThat(result.getCodec()).isEqualTo(GZIP);
      assertThat(result.getStatistics().genericGetMin()).isEqualTo(7);
      assertThat(result.getStatistics().genericGetMax()).isEqualTo(11);
      assertThat(reader.readColumnIndex(result)).isNull();
    }
    try (var reader = ParquetReader.builder(new GroupReadSupport(), new org.apache.hadoop.fs.Path(output.toUri()))
        .build()) {
      int first = reader.read().getInteger("value", 0);
      int second = reader.read().getInteger("value", 0);
      assertThat(new int[] {first, second}).containsExactly(7, 11);
      assertThat(reader.read()).isNull();
    }
  }

  // The regular writer puts page statistics in the column index instead of the header.
  private static void writePage(OutputStream out, PageType type, int value, PageStats pageStats, Boolean isCompressed)
      throws IOException {
    byte[] bytes = BytesUtils.intToBytes(value);
    var page = new PageHeader(type, bytes.length, bytes.length);
    Statistics stats = null;
    if (pageStats == PageStats.FULL) {
      stats = new Statistics()
          .setMin_value(ByteBuffer.wrap(bytes))
          .setMax_value(ByteBuffer.wrap(bytes))
          .setNull_count(0);
    } else if (pageStats == PageStats.NULL_COUNT_ONLY) {
      stats = new Statistics().setNull_count(0);
    }
    if (type == PageType.DATA_PAGE) {
      page.setData_page_header(new DataPageHeader(1, PLAIN, RLE, RLE).setStatistics(stats));
    } else {
      var header = new DataPageHeaderV2(1, 0, 1, PLAIN, 0, 0).setStatistics(stats);
      if (isCompressed != null) {
        header.setIs_compressed(isCompressed);
      }
      page.setData_page_header_v2(header);
    }
    Util.writePageHeader(page, out);
    out.write(bytes);
  }
}
