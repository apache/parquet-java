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
    int capacity = Math.max(512, values.length * 16);
    PforValuesWriter.IntPforValuesWriter writer =
        new PforValuesWriter.IntPforValuesWriter(capacity, capacity, new HeapByteBufferAllocator(), vectorSize);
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
    int capacity = Math.max(512, values.length * 16);
    PforValuesWriter.LongPforValuesWriter writer = new PforValuesWriter.LongPforValuesWriter(
        capacity, capacity, new HeapByteBufferAllocator(), vectorSize);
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

  static void assertIntRoundTrip(int vectorSize, int... values) throws IOException {
    PforValuesReaderForInt reader = intReader(intPage(vectorSize, values), values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(reader.readInteger()).as("value at " + i).isEqualTo(values[i]);
    }
  }

  static void assertLongRoundTrip(int vectorSize, long... values) throws IOException {
    PforValuesReaderForLong reader = longReader(longPage(vectorSize, values), values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(reader.readLong()).as("value at " + i).isEqualTo(values[i]);
    }
  }
}
