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
package org.apache.parquet.column.values.pfor;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.HeapByteBufferAllocator;

/** Builds PFOR pages with the writers and reads them back, for the tests in this package. */
final class PforTestPages {

  private PforTestPages() {}

  static byte[] intPage(int vectorSize, int... values) throws IOException {
    return intPage(vectorSize, true, values);
  }

  static byte[] intPage(int vectorSize, boolean deltaEnabled, int... values) throws IOException {
    int capacity = Math.max(512, values.length * 16);
    PforConfig config =
        new PforConfig(deltaEnabled ? PforConfig.DeltaMode.SEQUENTIAL : PforConfig.DeltaMode.DISABLED);
    return intPage(
        new PforValuesWriter.IntPforValuesWriter(
            capacity, capacity, new HeapByteBufferAllocator(), vectorSize, config),
        values);
  }

  /** Writes the values with {@code writer} and closes it. */
  static byte[] intPage(PforValuesWriter.IntPforValuesWriter writer, int... values) throws IOException {
    try {
      for (int value : values) {
        writer.writeInteger(value);
      }
      return writer.getBytes().toByteArray();
    } finally {
      writer.close();
    }
  }

  static byte[] longPage(int vectorSize, long... values) throws IOException {
    return longPage(vectorSize, true, values);
  }

  static byte[] longPage(int vectorSize, boolean deltaEnabled, long... values) throws IOException {
    int capacity = Math.max(512, values.length * 16);
    PforConfig config =
        new PforConfig(deltaEnabled ? PforConfig.DeltaMode.SEQUENTIAL : PforConfig.DeltaMode.DISABLED);
    PforValuesWriter.LongPforValuesWriter writer = new PforValuesWriter.LongPforValuesWriter(
        capacity, capacity, new HeapByteBufferAllocator(), vectorSize, config);
    try {
      for (long value : values) {
        writer.writeLong(value);
      }
      return writer.getBytes().toByteArray();
    } finally {
      writer.close();
    }
  }

  static PforValuesReaderForInt intReader(byte[] page, int valueCount) throws IOException {
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(valueCount, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    return reader;
  }

  static PforValuesReaderForLong longReader(byte[] page, int valueCount) throws IOException {
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(valueCount, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    return reader;
  }

  static int[] decodeInts(byte[] page, int valueCount) throws IOException {
    PforValuesReaderForInt reader = intReader(page, valueCount);
    int[] values = new int[valueCount];
    for (int i = 0; i < valueCount; i++) {
      values[i] = reader.readInteger();
    }
    return values;
  }

  static long[] decodeLongs(byte[] page, int valueCount) throws IOException {
    PforValuesReaderForLong reader = longReader(page, valueCount);
    long[] values = new long[valueCount];
    for (int i = 0; i < valueCount; i++) {
      values[i] = reader.readLong();
    }
    return values;
  }

  static void assertIntRoundTrip(int vectorSize, int... values) throws IOException {
    assertIntRoundTrip(vectorSize, true, values);
  }

  static void assertIntRoundTrip(int vectorSize, boolean deltaEnabled, int... values) throws IOException {
    assertThat(decodeInts(intPage(vectorSize, deltaEnabled, values), values.length))
        .containsExactly(values);
  }

  static void assertLongRoundTrip(int vectorSize, long... values) throws IOException {
    assertLongRoundTrip(vectorSize, true, values);
  }

  static void assertLongRoundTrip(int vectorSize, boolean deltaEnabled, long... values) throws IOException {
    assertThat(decodeLongs(longPage(vectorSize, deltaEnabled, values), values.length))
        .containsExactly(values);
  }

  static int intLE(byte[] page, int pos) {
    return (page[pos] & 0xFF)
        | ((page[pos + 1] & 0xFF) << 8)
        | ((page[pos + 2] & 0xFF) << 16)
        | ((page[pos + 3] & 0xFF) << 24);
  }

  static long longLE(byte[] page, int pos) {
    return (intLE(page, pos) & 0xFFFFFFFFL) | ((long) intLE(page, pos + 4) << 32);
  }

  /** Where a vector starts: offsets count from the start of the offset array. */
  static int vectorPos(byte[] page, int vectorIdx) {
    int offsetsAt = PforConstants.PFOR_HEADER_SIZE;
    return offsetsAt + intLE(page, offsetsAt + vectorIdx * Integer.BYTES);
  }

  /** The bit width byte, delta flag included, of a vector whose info block is {@code vectorInfoSize}. */
  static int bitWidthByte(byte[] page, int vectorIdx, int vectorInfoSize) {
    return page[vectorPos(page, vectorIdx) + vectorInfoSize - 3] & 0xFF;
  }

  static int numExceptions(byte[] page, int vectorIdx, int vectorInfoSize) {
    int pos = vectorPos(page, vectorIdx) + vectorInfoSize - 2;
    return (page[pos] & 0xFF) | ((page[pos + 1] & 0xFF) << 8);
  }

  static int intNumExceptions(byte[] page, int vectorIdx) {
    return numExceptions(page, vectorIdx, PforConstants.INT32_VECTOR_INFO_SIZE);
  }

  static int longNumExceptions(byte[] page, int vectorIdx) {
    return numExceptions(page, vectorIdx, PforConstants.INT64_VECTOR_INFO_SIZE);
  }
}
