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
 * Chooses how a PFOR vector is encoded. A residual is a value minus the vector's frame of
 * reference, read as unsigned. At width {@code b} the residuals that need more than {@code b} bits
 * become exceptions, each costing a 16-bit position plus the value at full width, so the cost is
 * {@code numElements * b + exceptions(b) * (16 + valueBits)} and the planner keeps the cheapest
 * {@code b}.
 *
 * <p>The frame is any lower bound on the vector, not necessarily its minimum: a value below the
 * frame wraps to a huge residual and becomes an exception like a value above the packed window, so
 * the window can sit where the values cluster. See {@link #searchForInt}.
 *
 * <p>The same model decides the delta mode: a vector is costed as it stands and again as the
 * differences between successive values, and the cheaper one wins. See
 * {@link #chooseVectorPlanForInt}.
 */
final class PforPlanner {

  private PforPlanner() {
    // Utility class
  }

  /** The encoding of one vector. An INT32 writer narrows the long fields back to int losslessly. */
  static final class VectorPlan {
    final boolean delta;
    final long frameOfReference;
    /** The vector's first value, meaningful only when {@link #delta} is set. */
    final long startValue;

    final int bitWidth;
    final int numExceptions;
    final long costBits;

    VectorPlan(
        boolean delta, long frameOfReference, long startValue, int bitWidth, int numExceptions, long costBits) {
      this.delta = delta;
      this.frameOfReference = frameOfReference;
      this.startValue = startValue;
      this.bitWidth = bitWidth;
      this.numExceptions = numExceptions;
      this.costBits = costBits;
    }
  }

  private static final class BitWidthResult {
    final int bitWidth;
    final int numExceptions;
    final long costBits;

    BitWidthResult(int bitWidth, int numExceptions, long costBits) {
      this.bitWidth = bitWidth;
      this.numExceptions = numExceptions;
      this.costBits = costBits;
    }
  }

  private static final long INT32_EXCEPTION_BITS = 16 + 32;
  private static final long INT64_EXCEPTION_BITS = 16 + 64;

  private static final int DELTA_SAMPLE_TARGET = 128;

  private static final int FRAME_SEARCH_BITS = 8;

  private static final int FRAME_SEARCH_BUCKETS = 1 << FRAME_SEARCH_BITS;

  /** See {@link #chooseVectorPlanForInt(int[], int, int[], boolean, boolean)}. */
  static VectorPlan chooseVectorPlanForInt(int[] values, int numElements, int[] deltaScratch, boolean deltaEnabled) {
    return chooseVectorPlanForInt(values, numElements, deltaScratch, deltaEnabled, false);
  }

  /**
   * Decides how to encode one INT32 vector: as it stands, or as its differences.
   *
   * @param values the vector
   * @param numElements element count, greater than 0
   * @param deltaScratch scratch for {@code numElements} differences; holds them on return if the
   *     plan chose the delta mode, and is clobbered either way
   * @param deltaEnabled whether the delta mode may be chosen at all
   * @param forceDelta take the delta mode whatever it costs
   */
  static VectorPlan chooseVectorPlanForInt(
      int[] values, int numElements, int[] deltaScratch, boolean deltaEnabled, boolean forceDelta) {
    VectorPlan raw = searchForInt(values, numElements);
    // One element has no difference to take, and a zero-cost plan cannot be improved on.
    if (!deltaEnabled || (!forceDelta && (numElements < 2 || raw.costBits == 0))) {
      return raw;
    }

    // A delta vector also stores its first value at full width.
    final long startValueBits = 32;

    // A sampled estimate skips computing the differences when the estimate is not below the plain
    // cost. It can err in either direction near the boundary.
    if (!forceDelta && estimateDeltaCostBitsForInt(values, numElements) + startValueBits >= raw.costBits) {
      return raw;
    }

    computeDeltasForInt(values, numElements, deltaScratch);
    VectorPlan delta = searchForInt(deltaScratch, numElements);
    long deltaCost = delta.costBits + startValueBits;
    if (!forceDelta && deltaCost >= raw.costBits) {
      return raw;
    }
    return new VectorPlan(true, delta.frameOfReference, values[0], delta.bitWidth, delta.numExceptions, deltaCost);
  }

  /** See {@link #chooseVectorPlanForLong(long[], int, long[], boolean, boolean)}. */
  static VectorPlan chooseVectorPlanForLong(
      long[] values, int numElements, long[] deltaScratch, boolean deltaEnabled) {
    return chooseVectorPlanForLong(values, numElements, deltaScratch, deltaEnabled, false);
  }

  /** Decides how to encode one INT64 vector. See {@link #chooseVectorPlanForInt}. */
  static VectorPlan chooseVectorPlanForLong(
      long[] values, int numElements, long[] deltaScratch, boolean deltaEnabled, boolean forceDelta) {
    VectorPlan raw = searchForLong(values, numElements);
    if (!deltaEnabled || (!forceDelta && (numElements < 2 || raw.costBits == 0))) {
      return raw;
    }

    final long startValueBits = 64;
    if (!forceDelta && estimateDeltaCostBitsForLong(values, numElements) + startValueBits >= raw.costBits) {
      return raw;
    }

    computeDeltasForLong(values, numElements, deltaScratch);
    VectorPlan delta = searchForLong(deltaScratch, numElements);
    long deltaCost = delta.costBits + startValueBits;
    if (!forceDelta && deltaCost >= raw.costBits) {
      return raw;
    }
    return new VectorPlan(true, delta.frameOfReference, values[0], delta.bitWidth, delta.numExceptions, deltaCost);
  }

  /**
   * Chooses a frame and width for an INT32 vector. The range is bucketed and, for each candidate
   * width, a window slides over the bucket counts. Only whole buckets count as covered, so a
   * window's exception count is an upper bound. The window's frame is costed exactly and competes
   * with the minimum, so the result never costs more than the minimum frame.
   */
  private static VectorPlan searchForInt(int[] source, int numElements) {
    int min = source[0];
    int max = source[0];
    for (int i = 1; i < numElements; i++) {
      if (source[i] < min) {
        min = source[i];
      } else if (source[i] > max) {
        max = source[i];
      }
    }

    // Unsigned: the range spans the whole type when the ends sit at the extremes.
    int range = max - min;
    if (range == 0) {
      return new VectorPlan(false, min, 0, 0, 0, 0);
    }

    int rangeBits = bitWidthForInt(range);
    int shift = rangeBits > FRAME_SEARCH_BITS ? rangeBits - FRAME_SEARCH_BITS : 0;

    int[] bitsHist = new int[33];
    int[] counts = new int[FRAME_SEARCH_BUCKETS + 1];
    for (int i = 0; i < numElements; i++) {
      int offset = source[i] - min;
      bitsHist[bitWidthForInt(offset)]++;
      counts[offset >>> shift]++;
    }

    BitWidthResult best = cheapestWidth(bitsHist, 32, numElements, INT32_EXCEPTION_BITS);
    VectorPlan minPlan = new VectorPlan(false, min, 0, best.bitWidth, best.numExceptions, best.costBits);

    int numBuckets = (range >>> shift) + 1;
    FrameWindow window =
        scanFrameWindow(counts, numBuckets, shift, 32, numElements, INT32_EXCEPTION_BITS, best.costBits);
    if (window == null) {
      return minPlan;
    }

    // Lower the frame from the window's bucket boundary onto the smallest value the window covers.
    // A window that reaches the last bucket has no upper edge: that edge would be one past the
    // range whenever the offsets span the whole type.
    int windowLo = window.start << shift;
    boolean boundedAbove = window.end < numBuckets;
    int windowHi = boundedAbove ? window.end << shift : 0;

    int frameOffset = 0;
    boolean coversAnything = false;
    for (int i = 0; i < numElements; i++) {
      int offset = source[i] - min;
      if (Integer.compareUnsigned(offset, windowLo) < 0
          || (boundedAbove && Integer.compareUnsigned(offset, windowHi) >= 0)) {
        continue;
      }
      if (!coversAnything || Integer.compareUnsigned(offset, frameOffset) < 0) {
        frameOffset = offset;
        coversAnything = true;
      }
    }
    if (!coversAnything || frameOffset == 0) {
      return minPlan;
    }

    // The scan cannot see a window narrower than one bucket, so the width and exception count
    // come from an exact histogram at the frame it found.
    int scanFrame = min + frameOffset;
    int[] exactHist = new int[33];
    for (int i = 0; i < numElements; i++) {
      exactHist[bitWidthForInt(source[i] - scanFrame)]++;
    }
    BitWidthResult exact = cheapestWidth(exactHist, 32, numElements, INT32_EXCEPTION_BITS);
    if (exact.costBits >= best.costBits) {
      return minPlan;
    }
    return new VectorPlan(false, scanFrame, 0, exact.bitWidth, exact.numExceptions, exact.costBits);
  }

  /** See {@link #searchForInt}. */
  private static VectorPlan searchForLong(long[] source, int numElements) {
    long min = source[0];
    long max = source[0];
    for (int i = 1; i < numElements; i++) {
      if (source[i] < min) {
        min = source[i];
      } else if (source[i] > max) {
        max = source[i];
      }
    }

    long range = max - min;
    if (range == 0) {
      return new VectorPlan(false, min, 0, 0, 0, 0);
    }

    int rangeBits = bitWidthForLong(range);
    int shift = rangeBits > FRAME_SEARCH_BITS ? rangeBits - FRAME_SEARCH_BITS : 0;

    int[] bitsHist = new int[65];
    int[] counts = new int[FRAME_SEARCH_BUCKETS + 1];
    for (int i = 0; i < numElements; i++) {
      long offset = source[i] - min;
      bitsHist[bitWidthForLong(offset)]++;
      counts[(int) (offset >>> shift)]++;
    }

    BitWidthResult best = cheapestWidth(bitsHist, 64, numElements, INT64_EXCEPTION_BITS);
    VectorPlan minPlan = new VectorPlan(false, min, 0, best.bitWidth, best.numExceptions, best.costBits);
    int numBuckets = (int) (range >>> shift) + 1;
    FrameWindow window =
        scanFrameWindow(counts, numBuckets, shift, 64, numElements, INT64_EXCEPTION_BITS, best.costBits);
    if (window == null) {
      return minPlan;
    }

    long windowLo = (long) window.start << shift;
    boolean boundedAbove = window.end < numBuckets;
    long windowHi = boundedAbove ? (long) window.end << shift : 0;

    long frameOffset = 0;
    boolean coversAnything = false;
    for (int i = 0; i < numElements; i++) {
      long offset = source[i] - min;
      if (Long.compareUnsigned(offset, windowLo) < 0
          || (boundedAbove && Long.compareUnsigned(offset, windowHi) >= 0)) {
        continue;
      }
      if (!coversAnything || Long.compareUnsigned(offset, frameOffset) < 0) {
        frameOffset = offset;
        coversAnything = true;
      }
    }
    if (!coversAnything || frameOffset == 0) {
      return minPlan;
    }

    long scanFrame = min + frameOffset;
    int[] exactHist = new int[65];
    for (int i = 0; i < numElements; i++) {
      exactHist[bitWidthForLong(source[i] - scanFrame)]++;
    }
    BitWidthResult exact = cheapestWidth(exactHist, 64, numElements, INT64_EXCEPTION_BITS);
    if (exact.costBits >= best.costBits) {
      return minPlan;
    }
    return new VectorPlan(false, scanFrame, 0, exact.bitWidth, exact.numExceptions, exact.costBits);
  }

  /** A run of frame search buckets: the offsets in {@code [start << shift, end << shift)}. */
  private static final class FrameWindow {
    final int start;
    final int end;

    FrameWindow(int start, int end) {
      this.start = start;
      this.end = end;
    }
  }

  /**
   * Slides a window of {@code 2^w} offsets over the bucket counts for each width {@code w} from the
   * bucket size up. Returns the cheapest window costing less than {@code costToBeat}, or null.
   * Covered counts are whole buckets, so the window's cost is an upper bound: the scan can miss a
   * cheaper frame but never returns a costlier one.
   */
  private static FrameWindow scanFrameWindow(
      int[] counts,
      int numBuckets,
      int shift,
      int maxBits,
      int numElements,
      long exceptionBitsPerValue,
      long costToBeat) {
    int[] prefix = new int[numBuckets + 1];
    for (int b = 0; b < numBuckets; b++) {
      prefix[b + 1] = prefix[b] + counts[b];
    }

    int bestStart = -1;
    int bestEnd = 0;
    long bestCost = costToBeat;
    for (int w = shift; w <= maxBits; w++) {
      // Buckets under a width of w, clamped because a shift by 64 or more is not a shift in Java.
      int k = (w - shift) >= FRAME_SEARCH_BITS ? numBuckets : (int) Math.min(1L << (w - shift), numBuckets);
      for (int s = 0; s < numBuckets; s++) {
        int end = Math.min(s + k, numBuckets);
        long exceptions = numElements - (prefix[end] - prefix[s]);
        long cost = (long) numElements * w + exceptions * exceptionBitsPerValue;
        if (cost < bestCost) {
          bestCost = cost;
          bestStart = s;
          bestEnd = end;
        }
      }
      if (k >= numBuckets) {
        break; // one window already spans the data
      }
    }

    return bestStart < 0 ? null : new FrameWindow(bestStart, bestEnd);
  }

  /**
   * Returns the cheapest width for a histogram in which {@code bitsHist[b]} counts the residuals
   * that need exactly {@code b} bits. Ties keep the narrower width.
   */
  private static BitWidthResult cheapestWidth(
      int[] bitsHist, int maxBits, int numElements, long exceptionBitsPerValue) {
    long bestCost = Long.MAX_VALUE;
    int bestBitWidth = 0;
    int bestExceptions = 0;
    int exceptionsAbove = numElements - bitsHist[0];
    for (int b = 0; b <= maxBits; b++) {
      long cost = (long) numElements * b + (long) exceptionsAbove * exceptionBitsPerValue;
      if (cost < bestCost) {
        bestCost = cost;
        bestBitWidth = b;
        bestExceptions = exceptionsAbove;
      }
      if (b < maxBits) {
        exceptionsAbove -= bitsHist[b + 1];
      }
    }
    return new BitWidthResult(bestBitWidth, bestExceptions, bestCost);
  }

  /**
   * Fills {@code deltas} with the differences between successive values. {@code deltas[0]} is 0,
   * because the first value travels in the plan's start value. The subtraction wraps, and the
   * reader's prefix sum wraps the same way, so the round trip is exact across the type's range.
   */
  private static void computeDeltasForInt(int[] values, int numElements, int[] deltas) {
    deltas[0] = 0;
    for (int i = 1; i < numElements; i++) {
      deltas[i] = values[i] - values[i - 1];
    }
  }

  /** See {@link #computeDeltasForInt}. */
  private static void computeDeltasForLong(long[] values, int numElements, long[] deltas) {
    deltas[0] = 0;
    for (int i = 1; i < numElements; i++) {
      deltas[i] = values[i] - values[i - 1];
    }
  }

  /**
   * Estimates what packing the differences of an INT32 vector would cost, in bits, from a strided
   * sample of their widths. The differences are zigzagged, which for a range that straddles zero
   * evenly gives the width a frame at its lower end would. For a range that does not contain zero
   * the estimate overstates the width, for example a constant step.
   */
  private static long estimateDeltaCostBitsForInt(int[] values, int numElements) {
    int stride = Math.max(1, numElements / DELTA_SAMPLE_TARGET);
    int[] bitsHist = new int[33];
    int sampled = 0;
    for (int i = stride; i < numElements; i += stride) {
      bitsHist[bitWidthForInt(zigZagInt(values[i] - values[i - 1]))]++;
      sampled++;
    }
    if (sampled == 0) {
      return 0;
    }
    // Both terms of the model are per element, so the sample cost scales with the count.
    long sampleCost = cheapestWidth(bitsHist, 32, sampled, INT32_EXCEPTION_BITS).costBits;
    return sampleCost * numElements / sampled;
  }

  /** See {@link #estimateDeltaCostBitsForInt}. */
  private static long estimateDeltaCostBitsForLong(long[] values, int numElements) {
    int stride = Math.max(1, numElements / DELTA_SAMPLE_TARGET);
    int[] bitsHist = new int[65];
    int sampled = 0;
    for (int i = stride; i < numElements; i += stride) {
      bitsHist[bitWidthForLong(zigZagLong(values[i] - values[i - 1]))]++;
      sampled++;
    }
    if (sampled == 0) {
      return 0;
    }
    long sampleCost = cheapestWidth(bitsHist, 64, sampled, INT64_EXCEPTION_BITS).costBits;
    return sampleCost * numElements / sampled;
  }

  /** Maps a signed value onto an unsigned one of about the same magnitude. */
  private static int zigZagInt(int value) {
    return (value << 1) ^ (value >> 31);
  }

  /** See {@link #zigZagInt}. */
  private static long zigZagLong(long value) {
    return (value << 1) ^ (value >> 63);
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
