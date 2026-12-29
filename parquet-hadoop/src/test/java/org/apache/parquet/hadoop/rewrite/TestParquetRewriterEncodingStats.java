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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.InterOpTester;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestParquetRewriterEncodingStats {
  @Test
  void nullifyWithoutEncodingStats(@TempDir java.nio.file.Path tempDir) throws IOException {
    // This parquet-rs file has 14 non-null strings and no optional encoding_stats.
    Path input = new InterOpTester().GetInterOpFile("data_index_bloom_encoding_with_length.parquet", "d69d979");
    Path output = new Path(tempDir.resolve("masked.parquet").toUri());
    Configuration conf = new Configuration();
    try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(input, conf))) {
      var column = reader.getFooter().getBlocks().get(0).getColumns().get(0);
      assertThat(column.getEncodingStats()).isNull();
    }

    var options = new RewriteOptions.Builder(conf, List.of(input), output)
        .mask(Map.of("String", MaskMode.NULLIFY))
        .build();
    try (var rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }

    try (var reader = ParquetReader.builder(new GroupReadSupport(), output).build()) {
      for (int i = 0; i < 14; i++) {
        assertThat(reader.read().getFieldRepetitionCount("String")).isZero();
      }
      assertThat(reader.read()).isNull();
    }
  }
}
