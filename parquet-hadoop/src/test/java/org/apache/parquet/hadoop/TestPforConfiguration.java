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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.values.pfor.PforConfig;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class TestPforConfiguration {

  private static final int PFOR_HEADER_SIZE = 7;
  private static final int DELTA_FLAG = 0x80;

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
    // PFOR is off unless a job asks for it, and the delta mode defaults to SEQUENTIAL wherever PFOR is on
    assertThat(ParquetOutputFormat.getPforEnabled(conf)).isFalse();
    assertThat(ParquetOutputFormat.getPforDeltaMode(conf)).isEqualTo(PforConfig.DeltaMode.SEQUENTIAL);
  }

  @Test
  public void testTheKeyNamesAreTheDocumentedOnes() throws Exception {
    assertThat(ParquetOutputFormat.ENABLE_PFOR).isEqualTo("parquet.enable.pfor");
    assertThat(ParquetOutputFormat.PFOR_DELTA_MODE).isEqualTo("parquet.pfor.delta.mode");
  }

  @Test
  public void testSetModes() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.set(ParquetOutputFormat.PFOR_DELTA_MODE, "sequential");
    assertThat(ParquetOutputFormat.getPforEnabled(conf)).isTrue();
    assertThat(ParquetOutputFormat.getPforDeltaMode(conf)).isEqualTo(PforConfig.DeltaMode.SEQUENTIAL);

    conf.set(ParquetOutputFormat.PFOR_DELTA_MODE, "DISABLED");
    assertThat(ParquetOutputFormat.getPforDeltaMode(conf)).isEqualTo(PforConfig.DeltaMode.DISABLED);

    conf.set(ParquetOutputFormat.PFOR_DELTA_MODE, "fastlanes");
    assertThat(ParquetOutputFormat.getPforDeltaMode(conf)).isEqualTo(PforConfig.DeltaMode.FASTLANES);

    conf.set(ParquetOutputFormat.PFOR_DELTA_MODE, "bogus");
    assertThatThrownBy(() -> ParquetOutputFormat.getPforDeltaMode(conf))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("bogus");
  }

  @Test
  public void testTheKeysReachTheWriterProperties() throws Exception {
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.set(ParquetOutputFormat.PFOR_DELTA_MODE, "disabled");

    ParquetProperties.Builder builder = ParquetProperties.builder();
    if (ParquetOutputFormat.getPforEnabled(conf)) {
      builder.withPfor(new PforConfig(ParquetOutputFormat.getPforDeltaMode(conf)));
    }
    ParquetProperties props = builder.build();

    assertThat(props.isPforEnabled(intColumn())).isTrue();
    assertThat(props.getPforConfig(intColumn()).getDeltaMode()).isEqualTo(PforConfig.DeltaMode.DISABLED);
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

  // A delta vector sets bit 7 of its width byte. With the delta mode disabled for one column, that
  // column's pages hold no delta vector, while the other column's sorted values still use one.
  @ParameterizedTest
  @EnumSource(WriterVersion.class)
  public void hadoopDeltaKeySelectsOneColumn(WriterVersion version) throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType("message m { required int32 a; required int32 b; }");
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.set(ParquetOutputFormat.PFOR_DELTA_MODE + "#b", "disabled");
    conf.setBoolean(ParquetOutputFormat.ENABLE_DICTIONARY, false);
    conf.set(ParquetOutputFormat.WRITER_VERSION, version.name());
    GroupWriteSupport.setSchema(schema, conf);
    Path local = temp.resolve("pfor_delta_key_" + version.name() + ".parquet");

    RecordWriter<Void, Group> writer = new ParquetOutputFormat<Group>(new GroupWriteSupport())
        .getRecordWriter(conf, new org.apache.hadoop.fs.Path(local.toUri()), CompressionCodecName.UNCOMPRESSED);
    for (int i = 0; i < 2048; i++) {
      SimpleGroup row = new SimpleGroup(schema);
      row.add("a", 1_000_000 + 3 * i);
      row.add("b", 1_000_000 + 3 * i);
      writer.write(null, row);
    }
    writer.close(null);

    // The first vector's width byte follows the page header, the two offsets and the frame.
    int widthByteAt = PFOR_HEADER_SIZE + 2 * Integer.BYTES + Integer.BYTES;
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(local))) {
      PageReadStore rowGroup = reader.readNextRowGroup();
      for (ColumnDescriptor column : schema.getColumns()) {
        DataPage page = rowGroup.getPageReader(column).readPage();
        // Required columns carry no levels, so the values start the page in both versions.
        byte[] data = page instanceof DataPageV2
            ? ((DataPageV2) page).getData().toByteArray()
            : ((DataPageV1) page).getBytes().toByteArray();
        boolean delta = (data[widthByteAt] & DELTA_FLAG) != 0;
        assertThat(delta).as("delta vector in " + column).isEqualTo(column.getPath()[0].equals("a"));
      }
    }
  }

  // With the FastLanes delta key enabled for one column only, that column's pages declare packing
  // mode 1 while the other column stays on packing mode 0.
  @ParameterizedTest
  @EnumSource(WriterVersion.class)
  public void hadoopFastLanesDeltaKeySelectsOneColumn(WriterVersion version) throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType("message m { required int32 a; required int32 b; }");
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR, true);
    conf.setBoolean(ParquetOutputFormat.ENABLE_PFOR_FASTLANES_DELTA + "#a", true);
    conf.setBoolean(ParquetOutputFormat.ENABLE_DICTIONARY, false);
    conf.set(ParquetOutputFormat.WRITER_VERSION, version.name());
    GroupWriteSupport.setSchema(schema, conf);
    Path local = temp.resolve("pfor_fastlanes_delta_key_" + version.name() + ".parquet");

    RecordWriter<Void, Group> writer = new ParquetOutputFormat<Group>(new GroupWriteSupport())
        .getRecordWriter(conf, new org.apache.hadoop.fs.Path(local.toUri()), CompressionCodecName.UNCOMPRESSED);
    for (int i = 0; i < 2048; i++) {
      SimpleGroup row = new SimpleGroup(schema);
      row.add("a", 1_000_000 + 3 * i);
      row.add("b", 1_000_000 + 3 * i);
      writer.write(null, row);
    }
    writer.close(null);

    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(local))) {
      PageReadStore rowGroup = reader.readNextRowGroup();
      for (ColumnDescriptor column : schema.getColumns()) {
        DataPage page = rowGroup.getPageReader(column).readPage();
        // Required columns carry no levels, so the PFOR header starts the page in both versions.
        byte[] data = page instanceof DataPageV2
            ? ((DataPageV2) page).getData().toByteArray()
            : ((DataPageV1) page).getBytes().toByteArray();
        int packingMode = data[0] & 0xFF;
        int expectedMode = column.getPath()[0].equals("a")
            ? PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA
            : PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK;
        assertThat(packingMode).as("packing mode in " + column).isEqualTo(expectedMode);
      }
    }
  }
}
