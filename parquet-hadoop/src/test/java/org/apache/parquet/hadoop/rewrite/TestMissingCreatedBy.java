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

import static org.apache.parquet.hadoop.ParquetFileWriter.MAGIC;
import static org.apache.parquet.hadoop.rewrite.ParquetRewriter.ORIGINAL_CREATED_BY_KEY;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Type;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestMissingCreatedBy {
  @TempDir
  private Path tempDir;

  @Test
  void rewriteWithoutCreatedBy() throws IOException {
    assertThat(rewrite(List.of(input("unknown", null)))).containsEntry(ORIGINAL_CREATED_BY_KEY, "");
  }

  @Test
  void rewriteKeepsOnlyKnownWriters() throws IOException {
    assertThat(rewrite(List.of(input("unknown", null), input("known", "writer"))))
        .containsEntry(ORIGINAL_CREATED_BY_KEY, "writer");
  }

  private Map<String, String> rewrite(List<InputFile> inputs) throws IOException {
    Path output = tempDir.resolve("output.parquet");
    var options = new RewriteOptions.Builder(new PlainParquetConfiguration(), inputs, new LocalOutputFile(output))
        .build();
    try (var rewriter = new ParquetRewriter(options)) {
      rewriter.processBlocks();
    }
    try (var reader = ParquetFileReader.open(new LocalInputFile(output))) {
      return reader.getFooter().getFileMetaData().getKeyValueMetaData();
    }
  }

  // Write the footer directly because ParquetFileWriter always sets created_by.
  private InputFile input(String name, String createdBy) throws IOException {
    Path path = tempDir.resolve(name + ".parquet");
    var schema = List.of(
        new SchemaElement("record").setNum_children(1),
        new SchemaElement("value").setType(Type.INT32).setRepetition_type(FieldRepetitionType.REQUIRED));
    var footer = new FileMetaData(1, schema, 0, List.of()).setCreated_by(createdBy);
    try (var out = new LocalOutputFile(path).create(0)) {
      out.write(MAGIC);
      long start = out.getPos();
      Util.writeFileMetaData(footer, out);
      BytesUtils.writeIntLittleEndian(out, Math.toIntExact(out.getPos() - start));
      out.write(MAGIC);
    }
    return new LocalInputFile(path);
  }
}
