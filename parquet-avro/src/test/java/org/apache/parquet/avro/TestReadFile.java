/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.parquet.avro;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestReadFile {

  private static final MessageType SCHEMA = MessageTypeParser.parseMessageType("message test {\n"
      + "  optional group file (FILE) {\n"
      + "    optional binary uri (STRING);\n"
      + "    optional int64 offset;\n"
      + "    optional int64 size;\n"
      + "    optional binary content_type (STRING);\n"
      + "    optional binary checksum (STRING);\n"
      + "    optional binary inline;\n"
      + "  }\n"
      + "}\n");

  @Test
  public void testReadFileGroupAsRecord(@TempDir Path dir) throws IOException {
    org.apache.hadoop.fs.Path path = new org.apache.hadoop.fs.Path(new File(dir.toFile(), "f.parquet").toURI());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(SCHEMA)
        .withConf(new Configuration())
        .build()) {
      Group g = new SimpleGroupFactory(SCHEMA).newGroup();
      g.addGroup("file")
          .append("uri", "s3://b/k")
          .append("offset", 7L)
          .append("size", 42L)
          .append("content_type", "image/png")
          .append("checksum", "abc")
          .append("inline", Binary.fromConstantByteArray(new byte[] {1, 2, 3}));
      writer.write(g);
    }
    try (ParquetReader<GenericRecord> reader =
        AvroParquetReader.<GenericRecord>builder(path).build()) {
      GenericRecord file = (GenericRecord) reader.read().get("file");
      assertThat(file.get("uri").toString()).isEqualTo("s3://b/k");
      assertThat(file.get("offset")).isEqualTo(7L);
      assertThat(file.get("size")).isEqualTo(42L);
      assertThat(file.get("content_type").toString()).isEqualTo("image/png");
      assertThat(file.get("checksum").toString()).isEqualTo("abc");
      assertThat(file.get("inline")).isEqualTo(ByteBuffer.wrap(new byte[] {1, 2, 3}));
    }
  }
}
