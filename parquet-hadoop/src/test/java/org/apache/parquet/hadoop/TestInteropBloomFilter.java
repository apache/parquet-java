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
import static org.assertj.core.api.Assertions.assertThatCode;

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.junit.jupiter.api.Test;

public class TestInteropBloomFilter {

  private static final String CHANGESET = "d69d979";
  // parquet-testing: https://github.com/apache/parquet-testing/pull/22
  private static String DATA_INDEX_BLOOM_FILE = "data_index_bloom_encoding_stats.parquet";
  // parquet-testing: https://github.com/apache/parquet-testing/pull/43
  private static String DATA_INDEX_BLOOM_WITH_LENGTH_FILE = "data_index_bloom_encoding_with_length.parquet";

  private final InterOpTester interop = new InterOpTester();

  @Test
  public void testReadDataIndexBloomParquetFiles() throws IOException {
    Path filePath = interop.GetInterOpFile(DATA_INDEX_BLOOM_FILE, CHANGESET);

    int expectedRowCount = 14;
    String[] expectedValues = new String[] {
      "Hello",
      "This is",
      "a",
      "test",
      "How",
      "are you",
      "doing ",
      "today",
      "the quick",
      "brown fox",
      "jumps",
      "over",
      "the lazy",
      "dog"
    };

    String[] unexpectedValues = new String[] {"b", "c", "d"};

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), filePath).build()) {
      for (int i = 0; i < expectedRowCount; ++i) {
        Group group = reader.read();
        assertThat(group).as("Should not reach end of file").isNotNull();
        assertThat(group.getString(0, 0)).isEqualTo(expectedValues[i]);
      }
    }

    ParquetFileReader reader = new ParquetFileReader(
        HadoopInputFile.fromPath(filePath, new Configuration()),
        ParquetReadOptions.builder().build());
    List<BlockMetaData> blocks = reader.getRowGroups();
    blocks.forEach(block -> assertThatCode(() -> {
          assertThat(block.getRowCount()).isEqualTo(14);
          ColumnChunkMetaData idMeta = block.getColumns().get(0);
          BloomFilter bloomFilter = reader.readBloomFilter(idMeta);
          assertThat(bloomFilter).isNotNull();
          assertThat(idMeta.getBloomFilterOffset()).isEqualTo(192);
          assertThat(idMeta.getBloomFilterLength()).isEqualTo(-1);
          for (int i = 0; i < expectedRowCount; ++i) {
            assertThat(bloomFilter.findHash(bloomFilter.hash(Binary.fromString(expectedValues[i]))))
                .isTrue();
          }
          for (int i = 0; i < unexpectedValues.length; ++i) {
            assertThat(bloomFilter.findHash(bloomFilter.hash(Binary.fromString(unexpectedValues[i]))))
                .isFalse();
          }
          assertThat(idMeta.getTotalSize()).isEqualTo(152);
          assertThat(idMeta.getTotalUncompressedSize()).isEqualTo(163);
          assertThat(idMeta.getOffsetIndexReference().getOffset()).isEqualTo(181);
          assertThat(idMeta.getOffsetIndexReference().getLength()).isEqualTo(11);
          assertThat(idMeta.getColumnIndexReference().getOffset()).isEqualTo(156);
          assertThat(idMeta.getColumnIndexReference().getLength()).isEqualTo(25);
        })
        .doesNotThrowAnyException());
  }

  @Test
  public void testReadDataIndexBloomWithLengthParquetFiles() throws IOException {
    Path filePath = interop.GetInterOpFile(DATA_INDEX_BLOOM_WITH_LENGTH_FILE, CHANGESET);

    int expectedRowCount = 14;
    String[] expectedValues = new String[] {
      "Hello",
      "This is",
      "a",
      "test",
      "How",
      "are you",
      "doing ",
      "today",
      "the quick",
      "brown fox",
      "jumps",
      "over",
      "the lazy",
      "dog"
    };

    String[] unexpectedValues = new String[] {"b", "c", "d"};

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), filePath).build()) {
      for (int i = 0; i < expectedRowCount; ++i) {
        Group group = reader.read();
        assertThat(group).as("Should not reach end of file").isNotNull();
        assertThat(group.getString(0, 0)).isEqualTo(expectedValues[i]);
      }
    }

    ParquetFileReader reader = new ParquetFileReader(
        HadoopInputFile.fromPath(filePath, new Configuration()),
        ParquetReadOptions.builder().build());
    List<BlockMetaData> blocks = reader.getRowGroups();
    blocks.forEach(block -> assertThatCode(() -> {
          assertThat(block.getRowCount()).isEqualTo(14);
          ColumnChunkMetaData idMeta = block.getColumns().get(0);
          BloomFilter bloomFilter = reader.readBloomFilter(idMeta);
          assertThat(bloomFilter).isNotNull();
          assertThat(idMeta.getBloomFilterOffset()).isEqualTo(253);
          assertThat(idMeta.getBloomFilterLength()).isEqualTo(2064);
          for (int i = 0; i < expectedRowCount; ++i) {
            assertThat(bloomFilter.findHash(bloomFilter.hash(Binary.fromString(expectedValues[i]))))
                .isTrue();
          }
          for (int i = 0; i < unexpectedValues.length; ++i) {
            assertThat(bloomFilter.findHash(bloomFilter.hash(Binary.fromString(unexpectedValues[i]))))
                .isFalse();
          }
          assertThat(idMeta.getTotalSize()).isEqualTo(199);
          assertThat(idMeta.getTotalUncompressedSize()).isEqualTo(199);
          assertThat(idMeta.getOffsetIndexReference().getOffset()).isEqualTo(2342);
          assertThat(idMeta.getOffsetIndexReference().getLength()).isEqualTo(11);
          assertThat(idMeta.getColumnIndexReference().getOffset()).isEqualTo(2317);
          assertThat(idMeta.getColumnIndexReference().getLength()).isEqualTo(25);
        })
        .doesNotThrowAnyException());
  }
}
