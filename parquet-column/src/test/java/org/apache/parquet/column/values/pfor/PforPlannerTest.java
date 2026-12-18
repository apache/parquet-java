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
 * Tests for the PFOR planner.
 */
public class PforPlannerTest {

  @Test
  public void testBitWidthForInt() {
    assertThat(PforPlanner.bitWidthForInt(0)).isEqualTo(0);
    assertThat(PforPlanner.bitWidthForInt(1)).isEqualTo(1);
    assertThat(PforPlanner.bitWidthForInt(2)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForInt(3)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForInt(4)).isEqualTo(3);
    assertThat(PforPlanner.bitWidthForInt(255)).isEqualTo(8);
    assertThat(PforPlanner.bitWidthForInt(256)).isEqualTo(9);
    assertThat(PforPlanner.bitWidthForInt(65535)).isEqualTo(16);
    assertThat(PforPlanner.bitWidthForInt(Integer.MAX_VALUE)).isEqualTo(31);
    // Unsigned: -1 == 0xFFFFFFFF -> 32 bits
    assertThat(PforPlanner.bitWidthForInt(-1)).isEqualTo(32);
  }

  @Test
  public void testBitWidthForLong() {
    assertThat(PforPlanner.bitWidthForLong(0L)).isEqualTo(0);
    assertThat(PforPlanner.bitWidthForLong(1L)).isEqualTo(1);
    assertThat(PforPlanner.bitWidthForLong(2L)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForLong(3L)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForLong(4L)).isEqualTo(3);
    assertThat(PforPlanner.bitWidthForLong(255L)).isEqualTo(8);
    assertThat(PforPlanner.bitWidthForLong(256L)).isEqualTo(9);
    assertThat(PforPlanner.bitWidthForLong(65535L)).isEqualTo(16);
    assertThat(PforPlanner.bitWidthForLong((long) Integer.MAX_VALUE)).isEqualTo(31);
    assertThat(PforPlanner.bitWidthForLong(Long.MAX_VALUE)).isEqualTo(63);
    // Unsigned: -1 == 0xFFFFFFFFFFFFFFFF -> 64 bits
    assertThat(PforPlanner.bitWidthForLong(-1L)).isEqualTo(64);
  }

  @Test
  public void testBitWidthAllIdentical() {
    // All residuals are 0 -> bit_width=0, no exceptions
    int[] residuals = new int[1024];
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 1024);
    assertThat(result.bitWidth).isEqualTo(0);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testBitWidthNoOutliers() {
    // Residuals 0..255 -> all fit in 8 bits, no exceptions
    int[] residuals = new int[256];
    for (int i = 0; i < 256; i++) {
      residuals[i] = i;
    }
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 256);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testBitWidthSingleOutlier() {
    // 1023 values fit in 8 bits (0..255), 1 outlier at 100000
    // Cost at bw=8: 1024*8 + 1*48 = 8240
    // Cost at bw=17: 1024*17 + 0 = 17408
    // Cost at bw=0: 1020 nonzero residuals * 48 = 48960
    int[] residuals = new int[1024];
    for (int i = 0; i < 1023; i++) {
      residuals[i] = i % 256;
    }
    residuals[1023] = 100000;
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 1024);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(1);
  }

  @Test
  public void testBitWidthManyOutliers() {
    // All values need 32 bits -> bit_width=32, no exceptions
    int[] residuals = new int[100];
    for (int i = 0; i < 100; i++) {
      residuals[i] = Integer.MAX_VALUE - i;
    }
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 100);
    assertThat(result.bitWidth).isEqualTo(31);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testBitWidthSingleElement() {
    int[] residuals = {42};
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 1);
    assertThat(result.numExceptions).isEqualTo(0);
    assertThat(result.bitWidth >= 6).isTrue(); // 42 needs 6 bits
  }

  @Test
  public void testBitWidthAllZeros() {
    int[] residuals = new int[512];
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 512);
    assertThat(result.bitWidth).isEqualTo(0);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testBitWidthLongAllIdentical() {
    long[] residuals = new long[1024];
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForLong(residuals, 1024);
    assertThat(result.bitWidth).isEqualTo(0);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testBitWidthLongNoOutliers() {
    long[] residuals = new long[256];
    for (int i = 0; i < 256; i++) {
      residuals[i] = i;
    }
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForLong(residuals, 256);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testBitWidthLongSingleOutlier() {
    long[] residuals = new long[1024];
    for (int i = 0; i < 1023; i++) {
      residuals[i] = i % 256;
    }
    residuals[1023] = 10_000_000_000L;
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForLong(residuals, 1024);
    assertThat(result.bitWidth).isEqualTo(8);
    assertThat(result.numExceptions).isEqualTo(1);
  }

  @Test
  public void testBitWidthLongLargeValues() {
    long[] residuals = new long[100];
    for (int i = 0; i < 100; i++) {
      residuals[i] = Long.MAX_VALUE - i;
    }
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForLong(residuals, 100);
    assertThat(result.bitWidth).isEqualTo(63);
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testCostModelPrefersFewerExceptions() {
    // With 50% outliers, the cost model should widen bit width rather than
    // storing half the values as exceptions
    int[] residuals = new int[100];
    for (int i = 0; i < 50; i++) {
      residuals[i] = i; // 0..49 fit in 6 bits
    }
    for (int i = 50; i < 100; i++) {
      residuals[i] = 1000 + i; // need ~10 bits
    }
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 100);
    // Should choose to pack everything (10-11 bits) rather than 50 exceptions
    assertThat(result.numExceptions).isEqualTo(0);
  }

  @Test
  public void testCostModelNeverExceedsMaxBitWidth() {
    int[] residuals = {-1}; // 0xFFFFFFFF, needs 32 bits unsigned
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForInt(residuals, 1);
    assertThat(result.bitWidth <= 32).isTrue();
  }

  @Test
  public void testCostModelLongNeverExceedsMaxBitWidth() {
    long[] residuals = {-1L}; // 0xFFFFFFFFFFFFFFFF, needs 64 bits unsigned
    PforPlanner.BitWidthResult result = PforPlanner.findBitWidthForLong(residuals, 1);
    assertThat(result.bitWidth <= 64).isTrue();
  }
}
