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
import java.util.Collections;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests the scheduling of the row group size checks of {@link InternalParquetRecordWriter} (GH-2720).
 */
public class TestInternalParquetRecordWriter {

  private static final ParquetProperties PROPS = ParquetProperties.builder().build();
  private static final long MIN_CHECK = PROPS.getMinRowCountForPageSizeCheck();
  private static final long MAX_CHECK = PROPS.getMaxRowCountForPageSizeCheck();

  @TempDir
  private Path tempDir;

  @Test
  public void testNextMemCheckIsHalfwayToTheEstimatedRecordCount() {
    // 4000 records of 1000 bytes fit in the row group: check again halfway between 1000 and 4000
    assertThat(InternalParquetRecordWriter.nextMemCheck(1000, 1000, 4_000_000, PROPS))
        .isEqualTo(2500);
  }

  @Test
  public void testNextMemCheckIsAtLeastTheMinimum() {
    assertThat(InternalParquetRecordWriter.nextMemCheck(10, 1000, 20_000, PROPS))
        .isEqualTo(MIN_CHECK);
  }

  @Test
  public void testNextMemCheckIsAtMostTheMaximumAhead() {
    assertThat(InternalParquetRecordWriter.nextMemCheck(1000, 1, 128 * 1024 * 1024, PROPS))
        .isEqualTo(1000 + MAX_CHECK);
    assertThat(InternalParquetRecordWriter.nextMemCheck(1000, 1, Long.MAX_VALUE, PROPS))
        .isEqualTo(1000 + MAX_CHECK);
  }

  /**
   * Records smaller than a byte on average have an average size of 0 bytes. The estimated number of records in the
   * row group is then infinite, and used to overflow to a negative count, so that the size was checked after every
   * record.
   */
  @Test
  public void testNextMemCheckWithRecordsSmallerThanAByte() {
    assertThat(InternalParquetRecordWriter.nextMemCheck(1000, 0, 128 * 1024 * 1024, PROPS))
        .isEqualTo(1000 + MAX_CHECK);
    assertThat(InternalParquetRecordWriter.nextMemCheck(Integer.MAX_VALUE, 0, Long.MAX_VALUE, PROPS))
        .isEqualTo(Integer.MAX_VALUE + MAX_CHECK);
  }

  @Test
  public void testSizeIsNotCheckedForEveryRecordSmallerThanAByte() throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType("message test { required boolean flag; }");
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    Path file = tempDir.resolve("small-records.parquet");
    int recordCount = 100_000;
    CodecFactory codecFactory = new CodecFactory(new PlainParquetConfiguration(), PROPS.getPageSizeThreshold());
    InternalParquetRecordWriter<Group> writer = newWriter(file, schema, codecFactory);
    try {
      for (int i = 0; i < recordCount; i++) {
        writer.write(factory.newGroup().append("flag", true));
      }
      // The records are buffered in less than a byte each
      assertThat(writer.getDataSize()).isPositive().isLessThan(recordCount);
      assertThat(writer.getRecordCountForNextMemCheck()).isGreaterThan(recordCount);
    } finally {
      writer.close();
      codecFactory.release();
    }

    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
      // All the records were in the row group whose next size check is asserted above
      assertThat(reader.getRowGroups()).hasSize(1);
      assertThat(reader.getRecordCount()).isEqualTo(recordCount);
    }
  }

  private static InternalParquetRecordWriter<Group> newWriter(
      Path file, MessageType schema, CodecFactory codecFactory) throws IOException {
    ParquetConfiguration conf = new PlainParquetConfiguration();
    conf.set(GroupWriteSupport.PARQUET_EXAMPLE_SCHEMA, schema.toString());
    GroupWriteSupport writeSupport = new GroupWriteSupport();
    writeSupport.init(conf);

    ParquetFileWriter fileWriter = new ParquetFileWriter(
        new LocalOutputFile(file),
        schema,
        ParquetFileWriter.Mode.CREATE,
        ParquetWriter.DEFAULT_BLOCK_SIZE,
        ParquetWriter.MAX_PADDING_SIZE_DEFAULT,
        null,
        PROPS);
    fileWriter.start();
    return new InternalParquetRecordWriter<>(
        fileWriter,
        writeSupport,
        schema,
        Collections.emptyMap(),
        ParquetWriter.DEFAULT_BLOCK_SIZE,
        ColumnChunkPageWriteStore.compressorProvider(codecFactory, CompressionCodecName.UNCOMPRESSED, PROPS),
        false,
        PROPS);
  }
}
