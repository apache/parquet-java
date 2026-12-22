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

import org.apache.parquet.bytes.BytesUtils;

/**
 * Chooses the bit width of a PFOR vector. A residual is a value minus the vector's frame of
 * reference, read as unsigned. At width {@code b} the residuals that need more than {@code b} bits
 * become exceptions, each costing a 16-bit position plus the value at full width, so the cost is
 * {@code numElements * b + exceptions(b) * (16 + valueBits)} and the planner keeps the cheapest
 * {@code b}.
 */
final class PforPlanner {

  private PforPlanner() {
    // Utility class
  }

  /** A bit width and the number of residuals that do not fit in it. */
  static final class BitWidthResult {
    final int bitWidth;
    final int numExceptions;

    BitWidthResult(int bitWidth, int numExceptions) {
      this.bitWidth = bitWidth;
      this.numExceptions = numExceptions;
    }
  }

  /** The cheapest bit width for INT32 residuals. */
  static BitWidthResult findBitWidthForInt(int[] residuals, int numElements) {
    int[] bitsHist = new int[33];
    for (int i = 0; i < numElements; i++) {
      bitsHist[bitWidthForInt(residuals[i])]++;
    }
    return cheapestWidth(bitsHist, numElements, 32);
  }

  /** The cheapest bit width for INT64 residuals. */
  static BitWidthResult findBitWidthForLong(long[] residuals, int numElements) {
    int[] bitsHist = new int[65];
    for (int i = 0; i < numElements; i++) {
      bitsHist[bitWidthForLong(residuals[i])]++;
    }
    return cheapestWidth(bitsHist, numElements, 64);
  }

  /** {@code bitsHist[b]} counts the residuals that need exactly {@code b} bits. */
  private static BitWidthResult cheapestWidth(int[] bitsHist, int numElements, int valueBits) {
    long exceptionBits = 16 + valueBits;
    long bestCost = Long.MAX_VALUE;
    int bestBitWidth = 0;
    int bestExceptions = 0;
    int exceptionsAbove = numElements - bitsHist[0];
    for (int b = 0; b <= valueBits; b++) {
      long cost = (long) numElements * b + exceptionsAbove * exceptionBits;
      if (cost < bestCost) {
        bestCost = cost;
        bestBitWidth = b;
        bestExceptions = exceptionsAbove;
      }
      if (b < valueBits) {
        exceptionsAbove -= bitsHist[b + 1];
      }
    }
    return new BitWidthResult(bestBitWidth, bestExceptions);
  }

  /** The number of bits an unsigned int needs; 0 for 0. */
  static int bitWidthForInt(int value) {
    return BytesUtils.getWidthFromMaxInt(value);
  }

  /** The number of bits an unsigned long needs; 0 for 0. */
  static int bitWidthForLong(long value) {
    return BytesUtils.getWidthFromMaxLong(value);
  }
}
