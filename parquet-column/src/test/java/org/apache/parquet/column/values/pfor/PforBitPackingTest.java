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
import static org.apache.parquet.column.values.pfor.PforConstants.INT32_VECTOR_INFO_SIZE;
import static org.apache.parquet.column.values.pfor.PforConstants.INT64_VECTOR_INFO_SIZE;
import static org.apache.parquet.column.values.pfor.PforConstants.PFOR_HEADER_SIZE;
import static org.apache.parquet.column.values.pfor.PforTestPages.intPage;
import static org.apache.parquet.column.values.pfor.PforTestPages.intReader;
import static org.apache.parquet.column.values.pfor.PforTestPages.longPage;
import static org.apache.parquet.column.values.pfor.PforTestPages.longReader;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * PFOR round trips at the bit widths and group boundaries of the bit packing. Each page holds one
 * vector, and each test checks the width and exception count the writer stored.
 */
public class PforBitPackingTest {

  // One vector follows the header and its one-entry offset array. The vector info ends with the
  // bit width byte and the 2-byte exception count.
  private static final int VECTOR_START = PFOR_HEADER_SIZE + Integer.BYTES;

  private static int widthByte(byte[] page, int vectorInfoSize) {
    return page[VECTOR_START + vectorInfoSize - 3] & 0xFF;
  }

  private static int exceptionCount(byte[] page, int vectorInfoSize) {
    int at = VECTOR_START + vectorInfoSize - 2;
    return (page[at] & 0xFF) | ((page[at + 1] & 0xFF) << 8);
  }

  // Values from base to base + 2^width - 1 in shuffled order, with both ends present so the span
  // needs exactly width bits.
  private static int[] intsSpanning(int count, int base, int width, long seed) {
    Random random = new Random(seed);
    int[] values = new int[count];
    for (int i = 0; i < count; i++) {
      values[i] = base + (int) (random.nextLong() & ((1L << width) - 1));
    }
    values[count / 3] = base;
    values[2 * count / 3] = base + (int) ((1L << width) - 1);
    return values;
  }

  private static long[] longsSpanning(int count, long base, int width, long seed) {
    Random random = new Random(seed);
    long mask = width == 64 ? -1L : (1L << width) - 1;
    long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = base + (random.nextLong() & mask);
    }
    values[count / 3] = base;
    values[2 * count / 3] = base + mask;
    return values;
  }

  private static void assertIntPacking(int[] values, int width, int exceptions) throws Exception {
    byte[] page = intPage(DEFAULT_VECTOR_SIZE, values);
    assertThat(widthByte(page, INT32_VECTOR_INFO_SIZE)).as("bit width").isEqualTo(width);
    assertThat(exceptionCount(page, INT32_VECTOR_INFO_SIZE))
        .as("exceptions")
        .isEqualTo(exceptions);
    PforValuesReaderForInt reader = intReader(page, values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(reader.readInteger()).as("value at " + i).isEqualTo(values[i]);
    }
  }

  private static void assertLongPacking(long[] values, int width, int exceptions) throws Exception {
    byte[] page = longPage(DEFAULT_VECTOR_SIZE, values);
    assertThat(widthByte(page, INT64_VECTOR_INFO_SIZE)).as("bit width").isEqualTo(width);
    assertThat(exceptionCount(page, INT64_VECTOR_INFO_SIZE))
        .as("exceptions")
        .isEqualTo(exceptions);
    PforValuesReaderForLong reader = longReader(page, values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(reader.readLong()).as("value at " + i).isEqualTo(values[i]);
    }
  }

  // Columns: value count, base, bit width, seed. 13 values at width 8 fill one group of 8 and leave a
  // partial group of 5; 8 values are exactly one group; 7 values are less than one group.
  @ParameterizedTest
  @CsvSource({
    "100, 1000, 1, 1",
    "1024, 5000, 8, 8",
    "1024, -30000, 16, 16",
    "64, -2147483648, 32, 32",
    "13, 700, 8, 13",
    "8, 10, 7, 7",
    "7, 1, 3, 3"
  })
  public void testIntBitWidth(int count, int base, int width, long seed) throws Exception {
    assertIntPacking(intsSpanning(count, base, width, seed), width, 0);
  }

  // Columns: value count, base, bit width, seed.
  @ParameterizedTest
  @CsvSource({
    "100, 1000000, 1, 1",
    "1024, 1099511627776, 32, 32",
    "16, -9223372036854775808, 64, 64",
    "13, 100000, 20, 20"
  })
  public void testLongBitWidth(int count, long base, int width, long seed) throws Exception {
    assertLongPacking(longsSpanning(count, base, width, seed), width, 0);
  }

  @Test
  public void testPageHeaderFormat() throws Exception {
    int[] ints = new int[100];
    long[] longs = new long[100];
    for (int i = 0; i < 100; i++) {
      ints[i] = i;
      longs[i] = i;
    }
    assertPageHeader(intPage(DEFAULT_VECTOR_SIZE, ints), Integer.BYTES);
    assertPageHeader(longPage(DEFAULT_VECTOR_SIZE, longs), Long.BYTES);
  }

  private static void assertPageHeader(byte[] page, int valueByteWidth) {
    ByteBuffer buf = ByteBuffer.wrap(page).order(ByteOrder.LITTLE_ENDIAN);

    assertThat(buf.get(0) & 0xFF).as("packing_mode").isZero();
    assertThat(buf.get(1) & 0xFF).as("log_vector_size").isEqualTo(10);
    assertThat(buf.get(2) & 0xFF).as("value_byte_width").isEqualTo(valueByteWidth);

    buf.position(3);
    assertThat(buf.getInt()).as("num_elements").isEqualTo(100);
  }

  // Half the values sit near 1,000,000, so patching them costs more than packing every value at
  // the width that reaches them.
  @Test
  public void testIntManyExceptions() throws Exception {
    int[] values = new int[100];
    for (int i = 0; i < 100; i++) {
      values[i] = (i % 2 == 0) ? i : 1_000_000 + i;
    }
    assertIntPacking(values, 20, 0);
  }

  // A patch costs more bits than a value packed at full width, so a vector is never all exceptions.
  // The nearest is width 0 with every value but the frame patched.
  @Test
  public void testIntAllButTheFrameAreExceptions() throws Exception {
    assertIntPacking(new int[] {Integer.MIN_VALUE, 0}, 0, 1);
  }

  @Test
  public void testLongAllButTheFrameAreExceptions() throws Exception {
    assertLongPacking(new long[] {Long.MIN_VALUE, 0L}, 0, 1);
  }

  // Here patching the 50 far values at 80 bits each costs less than widening all 100 values from 7
  // to 63 bits.
  @Test
  public void testLongManyExceptions() throws Exception {
    long[] values = new long[100];
    for (int i = 0; i < 100; i++) {
      values[i] = (i % 2 == 0) ? i : Long.MAX_VALUE - i;
    }
    assertLongPacking(values, 7, 50);
  }
}
