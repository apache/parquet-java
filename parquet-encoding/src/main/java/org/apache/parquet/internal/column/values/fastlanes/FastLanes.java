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

/**
 * FastLanes' FL_ORDER permutation (Afroozeh and Boncz, VLDB 2023) for one block, at 32-bit lanes.
 * Position {@code p} holds the value at file index
 * {@code (p % 16) * 64 + FL_ORDER[(p / 16) % 8] * 8 + p / 128}, with
 * {@code FL_ORDER = {0, 4, 2, 6, 1, 5, 3, 7}}. Lane {@code l} then holds the 32 consecutive values
 * from its run start, so a difference down a lane is the difference of adjacent values. Step
 * {@code k} of every lane sits in the chain row of {@code k}, so a lane's running sum visits the
 * rows in chain order, not 0, 1, 2 and so on. {@code FastLanesKernels} packs a block in the
 * FastLanes container.
 */
public final class FastLanes {

  private FastLanes() {
    // Utility class
  }

  public static final int BLOCK_SIZE = 1024;

  public static final int LANES = 32;

  private static final int ROWS = 32;

  private static final int[] FL_ORDER = {0, 4, 2, 6, 1, 5, 3, 7};

  private static final int[] CHAIN_ROWS = new int[ROWS];
  private static final int[] RUN_STARTS = new int[LANES];

  static {
    for (int k = 0; k < ROWS; k++) {
      CHAIN_ROWS[k] = chainRow(k);
    }
    for (int l = 0; l < LANES; l++) {
      RUN_STARTS[l] = runStart(l);
    }
  }

  /** The file index of the value at {@code position}. */
  static int fileIndex(int position) {
    return (position % 16) * 64 + FL_ORDER[(position / 16) % 8] * 8 + position / 128;
  }

  /**
   * The run start of {@code lane}: the lane holds file indexes {@code runStart(lane)} to
   * {@code runStart(lane) + 31}.
   *
   * @param lane lane index in {@code [0, LANES)}
   * @return starting file index for {@code lane}
   * @throws IllegalArgumentException if {@code lane} is outside {@code [0, LANES)}
   */
  public static int runStart(int lane) {
    if (lane < 0 || lane >= LANES) {
      throw new IllegalArgumentException("FastLanes lane out of range [0, " + LANES + "): " + lane);
    }
    return (lane % 16) * 64 + FL_ORDER[lane / 16] * 8;
  }

  /** The row that holds step {@code step} of every lane. */
  static int chainRow(int step) {
    return (FL_ORDER[step / 8] * 16 + (step % 8) * 128) / 32;
  }

  /** File order to FL_ORDER: {@code grid[p]} receives {@code in[fileIndex(p)]}. */
  public static void transpose(int[] in, int[] grid) {
    for (int k = 0; k < ROWS; k++) {
      int row = CHAIN_ROWS[k] * LANES;
      for (int l = 0; l < LANES; l++) {
        grid[row + l] = in[RUN_STARTS[l] + k];
      }
    }
  }
}
