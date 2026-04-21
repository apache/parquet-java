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

import org.junit.jupiter.api.Test;

/**
 * Tests for PFOR cost model and bit width utilities.
 */
public class PforEncoderDecoderTest {

  @Test
  public void testBitWidthForInt() {
    assertThat(PforEncoderDecoder.bitWidthForInt(0)).isEqualTo(0);
    assertThat(PforEncoderDecoder.bitWidthForInt(1)).isEqualTo(1);
    assertThat(PforEncoderDecoder.bitWidthForInt(2)).isEqualTo(2);
    assertThat(PforEncoderDecoder.bitWidthForInt(3)).isEqualTo(2);
    assertThat(PforEncoderDecoder.bitWidthForInt(4)).isEqualTo(3);
    assertThat(PforEncoderDecoder.bitWidthForInt(255)).isEqualTo(8);
    assertThat(PforEncoderDecoder.bitWidthForInt(256)).isEqualTo(9);
    assertThat(PforEncoderDecoder.bitWidthForInt(65535)).isEqualTo(16);
    assertThat(PforEncoderDecoder.bitWidthForInt(Integer.MAX_VALUE)).isEqualTo(31);
    // Unsigned: -1 == 0xFFFFFFFF -> 32 bits
    assertThat(PforEncoderDecoder.bitWidthForInt(-1)).isEqualTo(32);
  }

  @Test
  public void testBitWidthForLong() {
    assertThat(PforEncoderDecoder.bitWidthForLong(0L)).isEqualTo(0);
    assertThat(PforEncoderDecoder.bitWidthForLong(1L)).isEqualTo(1);
    assertThat(PforEncoderDecoder.bitWidthForLong(2L)).isEqualTo(2);
    assertThat(PforEncoderDecoder.bitWidthForLong(3L)).isEqualTo(2);
    assertThat(PforEncoderDecoder.bitWidthForLong(4L)).isEqualTo(3);
    assertThat(PforEncoderDecoder.bitWidthForLong(255L)).isEqualTo(8);
    assertThat(PforEncoderDecoder.bitWidthForLong(256L)).isEqualTo(9);
    assertThat(PforEncoderDecoder.bitWidthForLong(65535L)).isEqualTo(16);
    assertThat(PforEncoderDecoder.bitWidthForLong((long) Integer.MAX_VALUE)).isEqualTo(31);
    assertThat(PforEncoderDecoder.bitWidthForLong(Long.MAX_VALUE)).isEqualTo(63);
    // Unsigned: -1 == 0xFFFFFFFFFFFFFFFF -> 64 bits
    assertThat(PforEncoderDecoder.bitWidthForLong(-1L)).isEqualTo(64);
  }

  @Test
  public void testOptimalBitWidthAllIdentical() {
    // All deltas are 0 -> bit_width=0, no exceptions
    int[] deltas = new int[1024];
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 1024);
    assertThat(result.bitWidth).isEqualTo(0);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testOptimalBitWidthNoOutliers() {
    // Deltas 0..255 -> all fit in 8 bits, no exceptions
    int[] deltas = new int[256];
    for (int i = 0; i < 256; i++) {
      deltas[i] = i;
    }
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 256);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testOptimalBitWidthSingleOutlier() {
    // 1023 values fit in 8 bits (0..255), 1 outlier at 100000
    // Cost at bw=8: 1024*8 + 1*48 = 8240
    // Cost at bw=17: 1024*17 + 0 = 17408
    // Cost at bw=0: 1020 nonzero deltas * 48 = 48960
    int[] deltas = new int[1024];
    for (int i = 0; i < 1023; i++) {
      deltas[i] = i % 256;
    }
    deltas[1023] = 100000;
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 1024);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(1);
  }

  @Test
  public void testOptimalBitWidthManyOutliers() {
    // All values need 32 bits -> bit_width=32, no exceptions
    int[] deltas = new int[100];
    for (int i = 0; i < 100; i++) {
      deltas[i] = Integer.MAX_VALUE - i;
    }
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 100);
    assertThat(result.bitWidth).isEqualTo(31);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testOptimalBitWidthSingleElement() {
    int[] deltas = {42};
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 1);
    assertThat(result.numExceptions).isEqualTo(0);
    assertThat(result.bitWidth >= 6).isTrue(); // 42 needs 6 bits
  }

  @Test
  public void testOptimalBitWidthAllZeros() {
    int[] deltas = new int[512];
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 512);
    assertThat(result.bitWidth).isEqualTo(0);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testOptimalBitWidthLongAllIdentical() {
    long[] deltas = new long[1024];
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForLong(deltas, 1024);
    assertThat(result.bitWidth).isEqualTo(0);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testOptimalBitWidthLongNoOutliers() {
    long[] deltas = new long[256];
    for (int i = 0; i < 256; i++) {
      deltas[i] = i;
    }
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForLong(deltas, 256);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testOptimalBitWidthLongSingleOutlier() {
    long[] deltas = new long[1024];
    for (int i = 0; i < 1023; i++) {
      deltas[i] = i % 256;
    }
    deltas[1023] = 10_000_000_000L;
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForLong(deltas, 1024);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(1);
  }

  @Test
  public void testOptimalBitWidthLongLargeValues() {
    long[] deltas = new long[100];
    for (int i = 0; i < 100; i++) {
      deltas[i] = Long.MAX_VALUE - i;
    }
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForLong(deltas, 100);
    assertThat(result.bitWidth).isEqualTo(63);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testCostModelPrefersFewerExceptions() {
    // With 50% outliers, the cost model should widen bit width rather than
    // storing half the values as exceptions
    int[] deltas = new int[100];
    for (int i = 0; i < 50; i++) {
      deltas[i] = i; // 0..49 fit in 6 bits
    }
    for (int i = 50; i < 100; i++) {
      deltas[i] = 1000 + i; // need ~10 bits
    }
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 100);
    // Should choose to pack everything (10-11 bits) rather than 50 exceptions
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testCostModelNeverExceedsMaxBitWidth() {
    int[] deltas = {-1}; // 0xFFFFFFFF, needs 32 bits unsigned
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForInt(deltas, 1);
    assertThat(result.bitWidth <= 32).isTrue();
  }

  @Test
  public void testCostModelLongNeverExceedsMaxBitWidth() {
    long[] deltas = {-1L}; // 0xFFFFFFFFFFFFFFFF, needs 64 bits unsigned
    PforEncoderDecoder.BitWidthResult result = PforEncoderDecoder.findOptimalBitWidthForLong(deltas, 1);
    assertThat(result.bitWidth <= 64).isTrue();
  }
}
