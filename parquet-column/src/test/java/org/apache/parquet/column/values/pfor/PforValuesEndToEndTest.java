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

import static org.apache.parquet.column.values.pfor.PforConstants.DEFAULT_VECTOR_SIZE;
import static org.apache.parquet.column.values.pfor.PforTestPages.assertIntRoundTrip;
import static org.apache.parquet.column.values.pfor.PforTestPages.assertLongRoundTrip;
import static org.apache.parquet.column.values.pfor.PforTestPages.intPage;
import static org.apache.parquet.column.values.pfor.PforTestPages.intReader;
import static org.apache.parquet.column.values.pfor.PforTestPages.longPage;
import static org.apache.parquet.column.values.pfor.PforTestPages.longReader;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Random;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.Encoding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Round trips from writer to page bytes to reader.
 */
public class PforValuesEndToEndTest {

  @Test
  public void testIntSimpleSequence() throws Exception {
    int[] values = new int[100];
    for (int i = 0; i < 100; i++) {
      values[i] = i;
    }
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @ParameterizedTest
  @ValueSource(ints = {42, 0})
  public void testIntConstantVector(int value) throws Exception {
    int[] values = new int[1024];
    Arrays.fill(values, value);
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testIntSingleElement() throws Exception {
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, 12345);
  }

  @Test
  public void testIntNegativeValues() throws Exception {
    int[] values = {-100, -50, -1, 0, 1, 50, 100};
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testIntMinMaxValues() throws Exception {
    int[] values = {Integer.MIN_VALUE, Integer.MAX_VALUE, 0, -1, 1};
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testIntWithOutliers() throws Exception {
    int[] values = new int[1024];
    for (int i = 0; i < 1024; i++) {
      values[i] = i % 100;
    }
    values[0] = 1_000_000;
    values[512] = -1_000_000;
    values[1023] = Integer.MAX_VALUE;
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testIntLargeRandom() throws Exception {
    Random rng = new Random(42);
    int[] values = new int[10000];
    for (int i = 0; i < 10000; i++) {
      values[i] = rng.nextInt();
    }
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testIntTpcdsLikeDateKeys() throws Exception {
    // Simulate TPC-DS date dimension keys: mostly sequential with a few gaps
    int[] values = new int[2048];
    for (int i = 0; i < 2048; i++) {
      values[i] = 2450815 + i + (i % 100 == 0 ? 100 : 0);
    }
    assertIntRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testLongSimpleSequence() throws Exception {
    long[] values = new long[100];
    for (int i = 0; i < 100; i++) {
      values[i] = i;
    }
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @ParameterizedTest
  @ValueSource(longs = {999999999999L, 0L})
  public void testLongConstantVector(long value) throws Exception {
    long[] values = new long[1024];
    Arrays.fill(values, value);
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testLongSingleElement() throws Exception {
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, Long.MAX_VALUE);
  }

  @Test
  public void testLongNegativeValues() throws Exception {
    long[] values = {-100_000_000_000L, -1L, 0L, 1L, 100_000_000_000L};
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testLongMinMaxValues() throws Exception {
    long[] values = {Long.MIN_VALUE, Long.MAX_VALUE, 0L, -1L, 1L};
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testLongWithOutliers() throws Exception {
    long[] values = new long[1024];
    for (int i = 0; i < 1024; i++) {
      values[i] = i % 100;
    }
    values[0] = Long.MAX_VALUE;
    values[512] = Long.MIN_VALUE;
    values[1023] = 10_000_000_000_000L;
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  @Test
  public void testLongLargeRandom() throws Exception {
    Random rng = new Random(42);
    long[] values = new long[10000];
    for (int i = 0; i < 10000; i++) {
      values[i] = rng.nextLong();
    }
    assertLongRoundTrip(DEFAULT_VECTOR_SIZE, values);
  }

  // One value, a full vector, a vector and one more, and several vectors, at each vector size.
  @ParameterizedTest
  @ValueSource(ints = {8, 64, 1024, 32768})
  public void roundTripsAtEveryVectorBoundary(int vectorSize) throws Exception {
    for (int count : new int[] {1, vectorSize, vectorSize + 1, 3 * vectorSize}) {
      int[] ints = new int[count];
      long[] longs = new long[count];
      for (int i = 0; i < count; i++) {
        ints[i] = i * 7 - 10_000;
        longs[i] = i * 1_000_000L - 1_500_000_000L;
      }
      assertIntRoundTrip(vectorSize, ints);
      assertLongRoundTrip(vectorSize, longs);
    }
  }

  @Test
  public void testIntWriterReset() throws Exception {
    PforValuesWriter.IntPforValuesWriter writer =
        new PforValuesWriter.IntPforValuesWriter(1024, 1024, new HeapByteBufferAllocator(), true, false);
    assertThat(writer.getEncoding()).isEqualTo(Encoding.PFOR);

    for (int i = 0; i < 100; i++) {
      writer.writeInteger(i);
    }
    assertThat(writer.getBytes().size()).isPositive();

    writer.reset();
    for (int i = 0; i < 50; i++) {
      writer.writeInteger(i * 2);
    }
    PforValuesReaderForInt reader = intReader(writer.getBytes().toByteArray(), 50);
    for (int i = 0; i < 50; i++) {
      assertThat(reader.readInteger()).isEqualTo(i * 2);
    }

    writer.close();
  }

  @Test
  public void testLongWriterReset() throws Exception {
    PforValuesWriter.LongPforValuesWriter writer =
        new PforValuesWriter.LongPforValuesWriter(1024, 1024, new HeapByteBufferAllocator(), true);

    for (int i = 0; i < 100; i++) {
      writer.writeLong(i * 1000L);
    }
    writer.getBytes();

    writer.reset();
    for (int i = 0; i < 50; i++) {
      writer.writeLong(i * 2000L);
    }
    PforValuesReaderForLong reader = longReader(writer.getBytes().toByteArray(), 50);
    for (int i = 0; i < 50; i++) {
      assertThat(reader.readLong()).isEqualTo(i * 2000L);
    }

    writer.close();
  }

  @Test
  public void testIntSkip() throws Exception {
    int[] values = new int[2048];
    for (int i = 0; i < 2048; i++) {
      values[i] = i;
    }

    PforValuesReaderForInt reader = intReader(intPage(DEFAULT_VECTOR_SIZE, values), values.length);

    reader.skip(1000);
    assertThat(reader.readInteger()).isEqualTo(1000);
    assertThat(reader.readInteger()).isEqualTo(1001);

    reader.skip(500);
    assertThat(reader.readInteger()).isEqualTo(1502);
  }

  @Test
  public void testLongSkip() throws Exception {
    long[] values = new long[2048];
    for (int i = 0; i < 2048; i++) {
      values[i] = i * 100L;
    }

    PforValuesReaderForLong reader = longReader(longPage(DEFAULT_VECTOR_SIZE, values), values.length);

    reader.skip(1000);
    assertThat(reader.readLong()).isEqualTo(100000L);
  }

  // An empty page still carries the 7-byte header, with num_elements 0.
  @Test
  public void emptyPageIsHeaderOnly() throws Exception {
    assertThat(intPage(DEFAULT_VECTOR_SIZE)).hasSize(PforConstants.PFOR_HEADER_SIZE);
    assertThat(longPage(DEFAULT_VECTOR_SIZE)).hasSize(PforConstants.PFOR_HEADER_SIZE);
  }

  // Whole vectors are encoded as they fill, so once the last vector is full the buffered size is
  // exactly the size of the page, header and offset array included.
  @Test
  public void bufferedSizeMatchesPageSizeAtVectorBoundary() throws Exception {
    PforValuesWriter.IntPforValuesWriter intWriter =
        new PforValuesWriter.IntPforValuesWriter(1024, 1 << 20, new HeapByteBufferAllocator(), true, false);
    PforValuesWriter.LongPforValuesWriter longWriter =
        new PforValuesWriter.LongPforValuesWriter(1024, 1 << 20, new HeapByteBufferAllocator(), true);
    assertThat(intWriter.getBufferedSize()).isZero();
    Random random = new Random(7);
    for (int i = 0; i < 3 * 1024; i++) {
      intWriter.writeInteger(random.nextInt(1000));
      longWriter.writeLong(random.nextInt(1000));
    }
    long intBuffered = intWriter.getBufferedSize();
    long longBuffered = longWriter.getBufferedSize();
    assertThat(intWriter.getBytes().size()).isEqualTo(intBuffered);
    assertThat(longWriter.getBytes().size()).isEqualTo(longBuffered);
    intWriter.close();
    longWriter.close();
  }
}
