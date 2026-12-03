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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Paths;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.DirectByteBufferAllocator;
import org.apache.parquet.column.values.pfor.PforValuesReaderForInt;
import org.apache.parquet.column.values.pfor.PforValuesReaderForLong;
import org.apache.parquet.column.values.pfor.PforValuesWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Checks the PFOR reader and writer against the golden PFOR pages in parquet-testing's data/pfor.
 * A page holds the encoded values of one data page, with no Parquet framing, beside the values it
 * decodes to. Each page must decode to its values, and encoding the values with the settings of its
 * family must reproduce the page byte for byte.
 */
public class TestInterOpPforPages {

  private static final String CHANGESET = "e9a5acd";
  private static final String SUBDIR = "data/pfor";

  private static final String[] COLUMNS = {
    "sorted_smooth",
    "sorted_spikes",
    "random_walk",
    "sawtooth",
    "timestamps_jitter",
    "constant",
    "constant_step",
    "descending",
    "random_full",
    "cluster_low_outliers",
  };

  private final InterOpTester interop = new InterOpTester();

  private byte[] read(String fileName) throws IOException {
    return Files.readAllBytes(
        Paths.get(interop.GetInterOpFile(fileName, CHANGESET, SUBDIR).toString()));
  }

  private int[] readInts(String fileName) throws IOException {
    ByteBuffer buffer = ByteBuffer.wrap(read(fileName)).order(ByteOrder.LITTLE_ENDIAN);
    int[] values = new int[buffer.remaining() / Integer.BYTES];
    buffer.asIntBuffer().get(values);
    return values;
  }

  private long[] readLongs(String fileName) throws IOException {
    ByteBuffer buffer = ByteBuffer.wrap(read(fileName)).order(ByteOrder.LITTLE_ENDIAN);
    long[] values = new long[buffer.remaining() / Long.BYTES];
    buffer.asLongBuffer().get(values);
    return values;
  }

  private static byte[] toArray(ByteBuffer buffer) {
    byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }

  /** A family of golden pages: the file suffix and the writer settings that reproduce it. */
  private enum PageFamily {
    PLAIN("plain", false, false, false),
    RAW("raw", false, false, false),
    AUTO("auto", true, false, false),
    // Every vector a delta vector, whatever it costs, so the delta path runs on every column.
    SEQ("seq", true, true, false),
    // Packing mode 1 is defined for INT32 only, so these families have no INT64 pages.
    FL("fl", true, true, true),
    FL_AUTO("flauto", true, false, true);

    final String suffix;
    final boolean deltaEnabled;
    final boolean forceDelta;
    final boolean fastLanesDeltaEnabled;

    PageFamily(String suffix, boolean deltaEnabled, boolean forceDelta, boolean fastLanesDeltaEnabled) {
      this.suffix = suffix;
      this.deltaEnabled = deltaEnabled;
      this.forceDelta = forceDelta;
      this.fastLanesDeltaEnabled = fastLanesDeltaEnabled;
    }
  }

  private void checkInt32(String column, PageFamily family, boolean reencode) throws IOException {
    String name = column + "." + family.suffix;
    int[] values = readInts(column + ".values");
    byte[] page = read(name + ".page");

    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(values.length, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < values.length; i++) {
      assertThat(reader.readInteger()).as(name + " value " + i).isEqualTo(values[i]);
    }
    if (!reencode) {
      return;
    }
    PforValuesWriter.IntPforValuesWriter writer = new PforValuesWriter.IntPforValuesWriter(
        1024, 1 << 20, new DirectByteBufferAllocator(), family.deltaEnabled, family.fastLanesDeltaEnabled);
    writer.setForceDelta(family.forceDelta);
    for (int value : values) {
      writer.writeInteger(value);
    }
    assertThat(toArray(writer.getBytes().toByteBuffer())).as(name).isEqualTo(page);
    writer.close();
  }

  private void checkInt64(String column, PageFamily family, boolean reencode) throws IOException {
    String name = column + ".i64." + family.suffix;
    long[] values = readLongs(column + ".i64.values");
    byte[] page = read(name + ".page");

    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(values.length, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < values.length; i++) {
      assertThat(reader.readLong()).as(name + " value " + i).isEqualTo(values[i]);
    }
    if (!reencode) {
      return;
    }
    PforValuesWriter.LongPforValuesWriter writer = new PforValuesWriter.LongPforValuesWriter(
        1024, 1 << 20, new DirectByteBufferAllocator(), family.deltaEnabled);
    writer.setForceDelta(family.forceDelta);
    for (long value : values) {
      writer.writeLong(value);
    }
    assertThat(toArray(writer.getBytes().toByteBuffer())).as(name).isEqualTo(page);
    writer.close();
  }

  @ParameterizedTest
  @EnumSource(value = PageFamily.class, names = "PLAIN", mode = EnumSource.Mode.EXCLUDE)
  public void goldenPagesRoundTripByteForByte(PageFamily family) throws IOException {
    for (String column : COLUMNS) {
      checkInt32(column, family, true);
      if (!family.fastLanesDeltaEnabled) {
        checkInt64(column, family, true);
      }
    }
  }

  // The plain pages frame each vector at its minimum. This writer searches for the frame, so they
  // are decoded but not re-encoded.
  @Test
  public void minimumFramePagesDecode() throws IOException {
    for (String column : COLUMNS) {
      checkInt32(column, PageFamily.PLAIN, false);
      checkInt64(column, PageFamily.PLAIN, false);
    }
  }
}
