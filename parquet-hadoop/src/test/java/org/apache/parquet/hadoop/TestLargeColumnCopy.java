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

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestLargeColumnCopy {
  private static final long GIB = 1L << 30;

  @ParameterizedTest
  @ValueSource(longs = {Integer.MAX_VALUE, 2 * GIB, 2 * GIB + 17})
  void copiesEntireColumnChunk(long size) throws IOException {
    MessageType schema = Types.buildMessage().required(BINARY).named("data").named("test");
    try (CountingInput input = new CountingInput();
        ParquetFileWriter writer = newWriter(schema)) {
      writer.start();
      writer.startBlock(1);
      long start = writer.getPos();
      writer.appendColumnChunk(schema.getColumns().get(0), input, chunk("data", 100, size), null, null, null);
      assertThat(input.getPos()).isEqualTo(100 + size);
      assertThat(writer.getPos()).isEqualTo(start + size);
      writer.endBlock();
      writer.end(Map.of());
    }
  }

  @Test
  void copiesAdjacentChunksAsOneLargeRange() throws IOException {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .named("a")
        .required(BINARY)
        .named("b")
        .named("test");
    BlockMetaData group = new BlockMetaData();
    group.setRowCount(1);
    group.addColumn(chunk("id", 4, 96));
    group.addColumn(chunk("a", 100, GIB));
    group.addColumn(chunk("b", 100 + GIB, GIB));

    try (CountingInput input = new CountingInput();
        ParquetFileWriter writer = newWriter(schema)) {
      writer.start();
      long start = writer.getPos();
      writer.appendRowGroup(input, group, true);
      assertThat(input.getPos()).isEqualTo(100 + 2 * GIB);
      assertThat(writer.getPos()).isEqualTo(start + 2 * GIB);
      writer.end(Map.of());
    }
  }

  private static ParquetFileWriter newWriter(MessageType schema) throws IOException {
    OutputFile file = mock(OutputFile.class);
    when(file.create(anyLong()))
        .thenReturn(HadoopStreams.wrap(new FSDataOutputStream(OutputStream.nullOutputStream(), null)));
    return new ParquetFileWriter(
        file,
        schema,
        ParquetFileWriter.Mode.CREATE,
        4 * GIB,
        0,
        null,
        ParquetProperties.builder().build());
  }

  private static ColumnChunkMetaData chunk(String name, long start, long size) {
    PrimitiveType type = Types.required(BINARY).named(name);
    return ColumnChunkMetaData.get(
        ColumnPath.get(name),
        type,
        CompressionCodecName.UNCOMPRESSED,
        null,
        Set.of(Encoding.PLAIN),
        Statistics.createStats(type),
        start,
        0,
        1,
        size,
        size);
  }

  // Exercise the full copy loop without allocating or writing gigabytes of data.
  private static class CountingInput extends DelegatingSeekableInputStream {
    private long pos;

    CountingInput() {
      super(InputStream.nullInputStream());
    }

    @Override
    public long getPos() {
      return pos;
    }

    @Override
    public void seek(long newPos) {
      pos = newPos;
    }

    @Override
    public int read(byte[] bytes, int off, int len) {
      Objects.checkFromIndexSize(off, len, bytes.length);
      pos += len;
      return len;
    }
  }
}
