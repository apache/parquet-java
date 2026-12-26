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
package org.apache.parquet.internal.column.values.fastlanes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Random;
import org.junit.jupiter.api.Test;

public class TestFastLanesKernels {

  /** Bit {@code b} of lane {@code l}'s stream is bit {@code b % 32} of word {@code (b / 32) * 32 + l}. */
  private static int streamBit(int[] packed, int lane, int bit) {
    return (packed[(bit / 32) * 32 + lane] >>> (bit % 32)) & 1;
  }

  @Test
  public void packMatchesTheLayoutDefinition() {
    Random random = new Random(7);
    int[] in = new int[1024];
    int[] packed = new int[1024];
    for (int w = 1; w <= 32; w++) {
      long mask = (1L << w) - 1;
      for (int i = 0; i < 1024; i++) {
        in[i] = (int) (random.nextInt() & mask);
      }
      FastLanesKernels.packBlock(w, in, packed);
      for (int row = 0; row < 32; row++) {
        for (int lane = 0; lane < 32; lane++) {
          int value = in[row * 32 + lane];
          for (int b = 0; b < w; b++) {
            assertThat(streamBit(packed, lane, row * w + b))
                .as("width " + w + " row " + row + " lane " + lane + " bit " + b)
                .isEqualTo((value >>> b) & 1);
          }
        }
      }
    }
  }

  @Test
  public void unpackInvertsPackAndAddsTheFrame() {
    Random random = new Random(11);
    int[] in = new int[1024];
    int[] packed = new int[1024];
    int[] grid = new int[1024];
    int[] expected = new int[1024];
    for (int w = 1; w <= 32; w++) {
      long mask = (1L << w) - 1;
      for (int i = 0; i < 1024; i++) {
        in[i] = (int) (random.nextInt() & mask);
        expected[i] = in[i] - 1000;
      }
      FastLanesKernels.packBlock(w, in, packed);
      FastLanesKernels.unpackBlock(w, packed, grid, -1000);
      assertThat(grid).as("width " + w).isEqualTo(expected);
    }
  }

  @Test
  public void widthZeroIsRejected() {
    assertThatThrownBy(() -> FastLanesKernels.unpackBlock(0, new int[1024], new int[1024], 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("outside 1..32");
  }

  @Test
  public void prefixSumAndUntransposeMatchesASumDownEachRun() {
    Random random = new Random(5);
    int[] deltas = new int[1024];
    int[] bases = new int[32];
    for (int i = 0; i < 1024; i++) {
      deltas[i] = random.nextInt(1000) - 500;
    }
    for (int l = 0; l < 32; l++) {
      bases[l] = random.nextInt();
    }
    int[] expected = new int[1024];
    for (int l = 0; l < 32; l++) {
      int sum = bases[l];
      for (int k = 0; k < 32; k++) {
        sum += deltas[FastLanes.chainRow(k) * 32 + l];
        expected[FastLanes.runStart(l) + k] = sum;
      }
    }
    int[] out = new int[1024];
    FastLanesKernels.prefixSumAndUntranspose(deltas.clone(), bases, out);
    assertThat(out).isEqualTo(expected);
  }

  @Test
  public void fusedDecodeMatchesTheUnfusedDecodeAtEveryWidth() {
    Random random = new Random(9);
    int[] residuals = new int[1024];
    int[] packed = new int[1024];
    int[] bases = new int[32];
    int[] grid = new int[1024];
    int[] expected = new int[1024];
    int[] fused = new int[1024];
    for (int w = 1; w <= 32; w++) {
      long mask = (1L << w) - 1;
      for (int i = 0; i < 1024; i++) {
        residuals[i] = (int) (random.nextInt() & mask);
      }
      for (int l = 0; l < 32; l++) {
        bases[l] = random.nextInt();
      }
      FastLanesKernels.packBlock(w, residuals, packed);
      FastLanesKernels.unpackBlock(w, packed, grid, -77);
      FastLanesKernels.prefixSumAndUntranspose(grid, bases, expected);
      FastLanesKernels.fusedDecode(w, packed, -77, bases, fused);
      assertThat(fused).as("width " + w).isEqualTo(expected);
    }
  }
}
