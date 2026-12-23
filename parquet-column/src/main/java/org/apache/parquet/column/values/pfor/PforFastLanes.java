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

import org.apache.parquet.internal.column.values.fastlanes.FastLanes;

/**
 * Packing mode 1. A delta vector of one full block of INT32 values stores its differences in
 * FL_ORDER, packed in the FastLanes container, after the 31 bases of lanes 1 to 31; lane 0's base
 * is the start value, and an exception position is a position in FL_ORDER. Every other vector,
 * including an INT64 vector and a short tail, is sequential. Neither side stores a per-vector
 * flag: both derive the layout from the packing mode, the delta flag and the element count.
 */
final class PforFastLanes {

  private PforFastLanes() {
    // Utility class
  }

  /** Lane 0's base is the start value, so only the other lanes' bases are stored. */
  static final int STORED_LANE_BASES = FastLanes.LANES - 1;

  static boolean pageCanUseFastLanes(int vectorSize) {
    return vectorSize == FastLanes.BLOCK_SIZE;
  }

  static boolean fastLanesApplies(int packingMode, boolean isDelta, int numElements) {
    return packingMode == PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA
        && isDelta
        && numElements == FastLanes.BLOCK_SIZE;
  }

  /**
   * Transposes the differences of a block into FL_ORDER. A lane's base is the value before its run,
   * and the first value for lane 0.
   *
   * @param deltas the differences of {@code values}; {@code deltas[0]} is 0
   * @param grid receives {@code deltas} in FL_ORDER
   * @param laneBases receives the 32 lane bases
   */
  static void encodeDelta(int[] values, int[] deltas, int[] grid, int[] laneBases) {
    FastLanes.transpose(deltas, grid);
    laneBases[0] = values[0];
    for (int l = 1; l < FastLanes.LANES; l++) {
      laneBases[l] = values[FastLanes.runStart(l) - 1];
    }
  }
}
