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
package org.apache.parquet.hadoop;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.values.pfor.PforConstants;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Writes PFOR columns into a Parquet file through ParquetWriter at both writer versions and reads
 * them back, so the encoding is checked through the footer and the page headers as well as the
 * values writer and reader. The optional columns hold nulls, so a page holds fewer PFOR values
 * than it has rows.
 */
public class TestPforFileRoundTrip {

  private static final MessageType SCHEMA = MessageTypeParser.parseMessageType("message pfor {\n"
      + "  required int32 sorted_int;\n"
      + "  optional int32 nullable_int;\n"
      + "  required int64 sorted_long;\n"
      + "  optional int64 nullable_long;\n"
      + "}");

  private static final int ROWS = 10_000;

  @TempDir
  Path temp;

  @Test
  public void roundTripsThroughV1Pages() throws IOException {
    writeAndCheck(WriterVersion.PARQUET_1_0, false);
  }

  @Test
  public void roundTripsThroughV2Pages() throws IOException {
    writeAndCheck(WriterVersion.PARQUET_2_0, false);
  }

  @Test
  public void fastLanesDeltaReachesTheBytes() throws IOException {
    writeAndCheck(WriterVersion.PARQUET_1_0, true);
    writeAndCheck(WriterVersion.PARQUET_2_0, true);
  }

  private static boolean isNull(int row) {
    return row % 7 == 3;
  }

  private void writeAndCheck(WriterVersion version, boolean fastLanesDeltaEnabled) throws IOException {
    Random random = new Random(42);
    int[] ints = new int[ROWS];
    long[] longs = new long[ROWS];
    int[] nullableInts = new int[ROWS];
    long[] nullableLongs = new long[ROWS];
    int x = 1000;
    for (int i = 0; i < ROWS; i++) {
      x += random.nextInt(7);
      ints[i] = x;
      longs[i] = 1_600_000_000_000L + i * 1000L + random.nextInt(50);
      // Mostly narrow values with a few outliers, so PFOR stores exceptions.
      nullableInts[i] = i % 211 == 0 ? Integer.MAX_VALUE - i : random.nextInt(100);
      nullableLongs[i] = i % 197 == 0 ? Long.MIN_VALUE + i : random.nextInt(100);
    }

    Path file = temp.resolve(
        "pfor_" + version.name().toLowerCase() + (fastLanesDeltaEnabled ? "_fastlanes" : "") + ".parquet");
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
        .withType(SCHEMA)
        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
        .withWriterVersion(version)
        .withDictionaryEncoding(false)
        .withPforEncoding(true)
        .withPforFastLanesDeltaEncoding(fastLanesDeltaEnabled)
        .withConf(new Configuration())
        .build()) {
      for (int i = 0; i < ROWS; i++) {
        SimpleGroup row = new SimpleGroup(SCHEMA);
        row.add("sorted_int", ints[i]);
        if (!isNull(i)) {
          row.add("nullable_int", nullableInts[i]);
        }
        row.add("sorted_long", longs[i]);
        if (!isNull(i)) {
          row.add("nullable_long", nullableLongs[i]);
        }
        writer.write(row);
      }
    }

    List<Group> rows = new ArrayList<>();
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        for (ColumnChunkMetaData column : block.getColumns()) {
          assertThat(column.getEncodings())
              .as("encodings of " + column.getPath() + " at " + version)
              .contains(Encoding.PFOR);
        }
      }
      MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(SCHEMA);
      PageReadStore pages;
      while ((pages = reader.readNextRowGroup()) != null) {
        RecordReader<Group> recordReader = columnIO.getRecordReader(pages, new GroupRecordConverter(SCHEMA));
        for (long i = 0; i < pages.getRowCount(); i++) {
          rows.add(recordReader.read());
        }
      }
    }

    // The required column carries no levels, so its first data page starts with the PFOR header,
    // whose first byte is the packing mode.
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
      DataPage page = reader.readNextRowGroup()
          .getPageReader(SCHEMA.getColumns().get(0))
          .readPage();
      byte[] data = page instanceof DataPageV2
          ? ((DataPageV2) page).getData().toByteArray()
          : ((DataPageV1) page).getBytes().toByteArray();
      assertThat((int) data[0])
          .as("packing mode at " + version)
          .isEqualTo(
              fastLanesDeltaEnabled
                  ? PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA
                  : PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK);
    }

    assertThat(rows).hasSize(ROWS);
    for (int i = 0; i < ROWS; i++) {
      Group row = rows.get(i);
      assertThat(row.getInteger("sorted_int", 0)).as("sorted_int at " + i).isEqualTo(ints[i]);
      assertThat(row.getLong("sorted_long", 0)).as("sorted_long at " + i).isEqualTo(longs[i]);
      if (isNull(i)) {
        assertThat(row.getFieldRepetitionCount("nullable_int")).isZero();
        assertThat(row.getFieldRepetitionCount("nullable_long")).isZero();
      } else {
        assertThat(row.getInteger("nullable_int", 0))
            .as("nullable_int at " + i)
            .isEqualTo(nullableInts[i]);
        assertThat(row.getLong("nullable_long", 0))
            .as("nullable_long at " + i)
            .isEqualTo(nullableLongs[i]);
      }
    }
  }
}
