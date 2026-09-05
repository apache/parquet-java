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

import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestPforConfiguration {

  private static final MessageType SCHEMA =
      MessageTypeParser.parseMessageType("message m { required int32 i; required double d; }");

  @TempDir
  Path temp;

  private static ColumnDescriptor intColumn() {
    return SCHEMA.getColumns().get(0);
  }

  private static ColumnDescriptor doubleColumn() {
    return SCHEMA.getColumns().get(1);
  }

  @Test
  public void testDefault() throws Exception {
    Configuration conf = new Configuration();
    // PFOR is off unless a job asks for it, and the delta mode is on wherever PFOR is
    assertThat(ParquetOutputFormat.getPforEnabled(conf)).isFalse();
    assertThat(ParquetOutputFormat.getPforDeltaEnabled(conf)).isTrue();
  }

  @Test
  public void testTheKeyNamesAreTheDocumentedOnes() throws Exception {
    assertThat(ParquetOutputFormat.ENABLE_PFOR).isEqualTo("parquet.enable.pfor");
    assertThat(ParquetOutputFormat.ENABLE_PFOR_DELTA).isEqualTo("parquet.enable.pfor.delta");
  }

  @Test
  public void testSetTrue() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR_DELTA, true);
    assertThat(ParquetOutputFormat.getPforEnabled(conf)).isTrue();
    assertThat(ParquetOutputFormat.getPforDeltaEnabled(conf)).isTrue();
  }

  @Test
  public void testSetFalse() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, false);
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR_DELTA, false);
    assertThat(ParquetOutputFormat.getPforEnabled(conf)).isFalse();
    assertThat(ParquetOutputFormat.getPforDeltaEnabled(conf)).isFalse();
  }

  @Test
  public void testTheDeltaModeCanBeTurnedOffWhilePforStaysOn() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR_DELTA, false);
    assertThat(ParquetOutputFormat.getPforEnabled(conf)).isTrue();
    assertThat(ParquetOutputFormat.getPforDeltaEnabled(conf)).isFalse();
  }

  @Test
  public void testTheKeysReachTheWriterProperties() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR_DELTA, false);

    ParquetProperties.Builder builder = ParquetProperties.builder();
    if (ParquetOutputFormat.getPforEnabled(conf)) {
      builder.withPfor(new org.apache.parquet.column.values.pfor.PforConfig(
          ParquetOutputFormat.getPforDeltaEnabled(conf)
              ? org.apache.parquet.column.values.pfor.PforConfig.DeltaMode.SEQUENTIAL
              : org.apache.parquet.column.values.pfor.PforConfig.DeltaMode.DISABLED));
    }
    ParquetProperties props = builder.build();

    assertThat(props.isPforEnabled(intColumn())).isTrue();
    assertThat(props.getPforConfig(intColumn()).getDeltaMode())
        .isEqualTo(org.apache.parquet.column.values.pfor.PforConfig.DeltaMode.DISABLED);
    // PFOR encodes INT32 and INT64 only, whatever the configuration says
    assertThat(props.isPforEnabled(doubleColumn())).isFalse();
  }

  // The Hadoop key takes a column path, like the dictionary key, so a job can turn PFOR on for one
  // column only.
  @Test
  public void hadoopKeySelectsOneColumn() throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType("message m { required int32 a; required int32 b; }");
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR + "#a", true);
    conf.setBoolean(ParquetOutputFormat.ENABLE_DICTIONARY, false);
    conf.set(ParquetOutputFormat.WRITER_VERSION, WriterVersion.PARQUET_2_0.name());
    GroupWriteSupport.setSchema(schema, conf);
    org.apache.hadoop.fs.Path file =
        new org.apache.hadoop.fs.Path(temp.resolve("pfor_key.parquet").toUri());

    RecordWriter<Void, Group> writer = new ParquetOutputFormat<Group>(new GroupWriteSupport())
        .getRecordWriter(conf, file, CompressionCodecName.UNCOMPRESSED);
    for (int i = 0; i < 2000; i++) {
      SimpleGroup row = new SimpleGroup(schema);
      row.add("a", i);
      row.add("b", i);
      writer.write(null, row);
    }
    writer.close(null);

    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(temp.resolve("pfor_key.parquet")))) {
      for (ColumnChunkMetaData column :
          reader.getFooter().getBlocks().get(0).getColumns()) {
        if (column.getPath().toDotString().equals("a")) {
          assertThat(column.getEncodings()).contains(Encoding.PFOR);
        } else {
          assertThat(column.getEncodings()).doesNotContain(Encoding.PFOR);
        }
      }
    }
  }
}
