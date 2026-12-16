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

import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.GroupFactory;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.TestFileBuilder;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestParquetRewriterBloomFilterPaths {

  private final Configuration conf = new Configuration();

  @ParameterizedTest(name = "transcode = {0}")
  @ValueSource(booleans = {false, true})
  public void testRewritePreservesBloomFiltersForCollidingDotStringPaths(boolean transcode) throws Exception {
    Path inputPath = writeBloomFilterPathCollisionFile();
    String outputFile = TestFileBuilder.createTempFile("test");

    RewriteOptions.Builder builder = new RewriteOptions.Builder(conf, List.of(inputPath), new Path(outputFile));
    if (transcode) {
      builder.transform(CompressionCodecName.GZIP);
    }

    ParquetRewriter rewriter = new ParquetRewriter(builder.build());
    rewriter.processBlocks();
    rewriter.close();

    // A codec change rewrites pages through processChunk; leaving the codec unchanged copies chunks
    // through appendColumnChunk. Both branches must retain component boundaries even though the two
    // columns below have the same dot-separated display name.
    Map<ColumnPath, List<BloomFilter>> inputBloomFilters = allBloomFilters(inputPath.toString());
    Map<ColumnPath, List<BloomFilter>> outputBloomFilters = allBloomFilters(outputFile);
    assertThat(outputBloomFilters).containsOnlyKeys(ColumnPath.get("a.b"), ColumnPath.get("a", "b"));
    assertThat(outputBloomFilters).isEqualTo(inputBloomFilters);
  }

  private Path writeBloomFilterPathCollisionFile() throws IOException {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("a.b")
        .requiredGroup()
        .required(BINARY)
        .as(stringType())
        .named("b")
        .named("a")
        .named("msg");
    GroupWriteSupport.setSchema(schema, conf);
    GroupFactory factory = new SimpleGroupFactory(schema);
    Path inputPath = new Path(TestFileBuilder.createTempFile("bloom-filter-path-collision"));

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(inputPath)
        .withConf(conf)
        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
        .withDictionaryEncoding(false)
        .withBloomFilterEnabled(true)
        .build()) {
      for (int i = 0; i < 100; i++) {
        Group group = factory.newGroup().append("a.b", "top-" + i);
        group.addGroup("a").append("b", "nested-" + i);
        writer.write(group);
      }
    }
    return inputPath;
  }

  private Map<ColumnPath, List<BloomFilter>> allBloomFilters(String path) throws Exception {
    Map<ColumnPath, List<BloomFilter>> allBloomFilters = new HashMap<>();
    ParquetReadOptions readOptions = ParquetReadOptions.builder().build();
    InputFile inputFile = HadoopInputFile.fromPath(new Path(path), conf);
    try (TransParquetFileReader reader = new TransParquetFileReader(inputFile, readOptions)) {
      ParquetMetadata metadata = reader.getFooter();
      for (BlockMetaData blockMetaData : metadata.getBlocks()) {
        for (ColumnChunkMetaData columnChunkMetaData : blockMetaData.getColumns()) {
          BloomFilter bloomFilter = reader.readBloomFilter(columnChunkMetaData);
          if (bloomFilter != null) {
            allBloomFilters
                .computeIfAbsent(columnChunkMetaData.getPath(), k -> new ArrayList<>())
                .add(bloomFilter);
          }
        }
      }
    }
    return allBloomFilters;
  }
}
