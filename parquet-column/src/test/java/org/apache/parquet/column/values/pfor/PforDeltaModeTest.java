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

import static org.apache.parquet.column.values.pfor.PforConstants.BIT_WIDTH_MASK;
import static org.apache.parquet.column.values.pfor.PforConstants.DELTA_FLAG;
import static org.apache.parquet.column.values.pfor.PforConstants.INT32_VECTOR_INFO_SIZE;
import static org.apache.parquet.column.values.pfor.PforConstants.INT64_VECTOR_INFO_SIZE;
import static org.apache.parquet.column.values.pfor.PforConstants.PFOR_HEADER_SIZE;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.DirectByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;

/**
 * Tests for the PFOR delta mode: the writer's per-vector choice between packing the values and
 * their differences, and the reader's prefix sum. The tests assert on bit 7 of the bit width byte
 * and on the start value, as well as on round trips.
 */
public class PforDeltaModeTest {

  // Page building and reading

  private static byte[] intPage(int[] values, int vectorSize, boolean deltaEnabled) throws Exception {
    PforValuesWriter.IntPforValuesWriter writer = null;
    try {
      int cap = Math.max(1024, values.length * 8);
      writer = new PforValuesWriter.IntPforValuesWriter(
          cap, cap, new DirectByteBufferAllocator(), vectorSize, deltaEnabled);
      for (int v : values) {
        writer.writeInteger(v);
      }
      return toBytes(writer.getBytes());
    } finally {
      if (writer != null) {
        writer.reset();
        writer.close();
      }
    }
  }

  private static byte[] longPage(long[] values, int vectorSize, boolean deltaEnabled) throws Exception {
    PforValuesWriter.LongPforValuesWriter writer = null;
    try {
      int cap = Math.max(1024, values.length * 16);
      writer = new PforValuesWriter.LongPforValuesWriter(
          cap, cap, new DirectByteBufferAllocator(), vectorSize, deltaEnabled);
      for (long v : values) {
        writer.writeLong(v);
      }
      return toBytes(writer.getBytes());
    } finally {
      if (writer != null) {
        writer.reset();
        writer.close();
      }
    }
  }

  private static byte[] toBytes(BytesInput bytes) throws Exception {
    ByteBuffer bb = bytes.toByteBuffer();
    byte[] out = new byte[bb.remaining()];
    bb.duplicate().get(out);
    return out;
  }

  private static int[] decodeInts(byte[] page, int count) throws Exception {
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    int[] out = new int[count];
    for (int i = 0; i < count; i++) {
      out[i] = reader.readInteger();
    }
    return out;
  }

  private static long[] decodeLongs(byte[] page, int count) throws Exception {
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    long[] out = new long[count];
    for (int i = 0; i < count; i++) {
      out[i] = reader.readLong();
    }
    return out;
  }

  private static void assertIntRoundTrip(int[] values, int vectorSize, boolean deltaEnabled) throws Exception {
    int[] decoded = decodeInts(intPage(values, vectorSize, deltaEnabled), values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(decoded[i]).as("value at " + i).isEqualTo(values[i]);
    }
  }

  private static void assertLongRoundTrip(long[] values, int vectorSize, boolean deltaEnabled) throws Exception {
    long[] decoded = decodeLongs(longPage(values, vectorSize, deltaEnabled), values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(decoded[i]).as("value at " + i).isEqualTo(values[i]);
    }
  }

  // Wire inspection. Offsets in the page are relative to the start of the offset
  // array, which begins right after the fixed header.

  private static int intLE(byte[] page, int pos) {
    return (page[pos] & 0xFF)
        | ((page[pos + 1] & 0xFF) << 8)
        | ((page[pos + 2] & 0xFF) << 16)
        | ((page[pos + 3] & 0xFF) << 24);
  }

  private static long longLE(byte[] page, int pos) {
    return (intLE(page, pos) & 0xFFFFFFFFL) | ((long) intLE(page, pos + 4) << 32);
  }

  private static int vectorPos(byte[] page, int vectorIdx) {
    return PFOR_HEADER_SIZE + intLE(page, PFOR_HEADER_SIZE + vectorIdx * Integer.BYTES);
  }

  private static int bitWidthByte(byte[] page, int vectorIdx, int vectorInfoSize) {
    return page[vectorPos(page, vectorIdx) + vectorInfoSize - 3] & 0xFF;
  }

  private static boolean intDeltaFlag(byte[] page, int vectorIdx) {
    return (bitWidthByte(page, vectorIdx, INT32_VECTOR_INFO_SIZE) & DELTA_FLAG) != 0;
  }

  private static boolean longDeltaFlag(byte[] page, int vectorIdx) {
    return (bitWidthByte(page, vectorIdx, INT64_VECTOR_INFO_SIZE) & DELTA_FLAG) != 0;
  }

  private static int intNumExceptions(byte[] page, int vectorIdx) {
    int pos = vectorPos(page, vectorIdx) + INT32_VECTOR_INFO_SIZE - 2;
    return (page[pos] & 0xFF) | ((page[pos + 1] & 0xFF) << 8);
  }

  private static int longNumExceptions(byte[] page, int vectorIdx) {
    int pos = vectorPos(page, vectorIdx) + INT64_VECTOR_INFO_SIZE - 2;
    return (page[pos] & 0xFF) | ((page[pos + 1] & 0xFF) << 8);
  }

  private static int[] monotoneInts(int count, int base, int step) {
    int[] values = new int[count];
    for (int i = 0; i < count; i++) {
      values[i] = base + i * step;
    }
    return values;
  }

  private static long[] monotoneLongs(int count, long base, long step) {
    long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = base + i * step;
    }
    return values;
  }

  @Test
  public void monotoneIntsAreWrittenAsDifferences() throws Exception {
    int[] values = monotoneInts(1024, 1_000_000, 7);
    byte[] page = intPage(values, 1024, true);

    assertThat(intDeltaFlag(page, 0)).as("delta flag").isTrue();
    // The differences are 0 then 7 repeated. A frame of 7 packs the run at width 0 and leaves the
    // leading 0 as the one exception, which costs less than charging every value the 3 bits that a
    // frame at the minimum would need.
    assertThat(intLE(page, vectorPos(page, 0))).as("frame").isEqualTo(7);
    assertThat(bitWidthByte(page, 0, INT32_VECTOR_INFO_SIZE) & BIT_WIDTH_MASK)
        .isEqualTo(0);
    assertThat(intNumExceptions(page, 0)).isEqualTo(1);
    // The start value sits between the vector info and the packed residuals.
    assertThat(intLE(page, vectorPos(page, 0) + INT32_VECTOR_INFO_SIZE)).isEqualTo(values[0]);
    assertIntRoundTrip(values, 1024, true);

    byte[] plain = intPage(values, 1024, false);
    assertThat(intDeltaFlag(plain, 0)).as("delta declined when disabled").isFalse();
    assertThat(page.length < plain.length)
        .as("differences pack smaller: " + page.length + " vs " + plain.length)
        .isTrue();
  }

  @Test
  public void monotoneLongsAreWrittenAsDifferences() throws Exception {
    long[] values = monotoneLongs(1024, 1_700_000_000_000L, 7);
    byte[] page = longPage(values, 1024, true);

    assertThat(longDeltaFlag(page, 0)).as("delta flag").isTrue();
    assertThat(bitWidthByte(page, 0, INT64_VECTOR_INFO_SIZE) & BIT_WIDTH_MASK)
        .isEqualTo(0);
    assertThat(longNumExceptions(page, 0)).isEqualTo(1);
    assertThat(longLE(page, vectorPos(page, 0) + INT64_VECTOR_INFO_SIZE)).isEqualTo(values[0]);
    assertLongRoundTrip(values, 1024, true);

    byte[] plain = longPage(values, 1024, false);
    assertThat(longDeltaFlag(plain, 0)).isFalse();
    assertThat(page.length < plain.length)
        .as("differences pack smaller: " + page.length + " vs " + plain.length)
        .isTrue();
  }

  @Test
  public void descendingValuesAreWrittenAsDifferences() throws Exception {
    // Every difference is negative, so the frame is negative.
    int[] values = monotoneInts(1024, 5_000_000, -11);
    byte[] page = intPage(values, 1024, true);
    assertThat(intDeltaFlag(page, 0)).isTrue();
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void nearMonotoneValuesRoundTrip() throws Exception {
    Random rnd = new Random(1234);
    int[] values = new int[2000];
    values[0] = 42;
    for (int i = 1; i < values.length; i++) {
      values[i] = values[i - 1] + rnd.nextInt(40) - 5;
    }
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void modeIsDecidedPerVector() throws Exception {
    // A monotone vector and a non-monotone one choose differently, so the flag is per vector.
    Random rnd = new Random(99);
    int[] values = new int[128];
    for (int i = 0; i < 64; i++) {
      values[i] = 500_000 + i * 3;
    }
    for (int i = 64; i < 128; i++) {
      values[i] = rnd.nextInt();
    }

    byte[] page = intPage(values, 64, true);
    assertThat(intDeltaFlag(page, 0)).as("vector 0 delta flag").isTrue();
    assertThat(intDeltaFlag(page, 1)).as("random vector does not").isFalse();
    assertIntRoundTrip(values, 64, true);
  }

  @Test
  public void randomValuesDeclineTheMode() throws Exception {
    Random rnd = new Random(7);
    int[] values = new int[1024];
    for (int i = 0; i < values.length; i++) {
      values[i] = rnd.nextInt();
    }
    byte[] page = intPage(values, 1024, true);
    assertThat(intDeltaFlag(page, 0)).isFalse();
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void constantVectorStaysPlain() throws Exception {
    // A width-0 vector gains nothing from differences, which would only add a start value.
    int[] values = new int[1024];
    java.util.Arrays.fill(values, -7);
    byte[] page = intPage(values, 1024, true);
    assertThat(intDeltaFlag(page, 0)).isFalse();
    assertThat(bitWidthByte(page, 0, INT32_VECTOR_INFO_SIZE) & BIT_WIDTH_MASK)
        .isEqualTo(0);
    assertIntRoundTrip(values, 1024, true);
  }

  // Differences and sums wrap, so values that cross the ends of the range round-trip.

  @Test
  public void intSequenceWrappingPastMaxRoundTrips() throws Exception {
    int[] values = new int[1024];
    int v = Integer.MAX_VALUE - 200;
    for (int i = 0; i < values.length; i++) {
      values[i] = v++;
    }
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void longSequenceWrappingPastMaxRoundTrips() throws Exception {
    long[] values = new long[1024];
    long v = Long.MAX_VALUE - 200;
    for (int i = 0; i < values.length; i++) {
      values[i] = v++;
    }
    assertLongRoundTrip(values, 1024, true);
  }

  @Test
  public void alternatingExtremesRoundTrip() throws Exception {
    int[] values = new int[1024];
    for (int i = 0; i < values.length; i++) {
      values[i] = (i % 2 == 0) ? Integer.MIN_VALUE : Integer.MAX_VALUE;
    }
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void alternatingLongExtremesRoundTrip() throws Exception {
    long[] values = new long[1024];
    for (int i = 0; i < values.length; i++) {
      values[i] = (i % 2 == 0) ? Long.MIN_VALUE : Long.MAX_VALUE;
    }
    assertLongRoundTrip(values, 1024, true);
  }

  // A forced delta plan leaves the differences in the scratch buffer, taken modulo the type.
  @Test
  public void differencesAreTakenUnsigned() throws Exception {
    int[] deltas = new int[2];
    PforPlanner.chooseVectorPlanForInt(new int[] {Integer.MIN_VALUE, Integer.MAX_VALUE}, 2, deltas, true, true);
    assertThat(deltas).containsExactly(0, -1);

    long[] longDeltas = new long[2];
    PforPlanner.chooseVectorPlanForLong(new long[] {Long.MIN_VALUE, Long.MAX_VALUE}, 2, longDeltas, true, true);
    assertThat(longDeltas).containsExactly(0L, -1L);
  }

  // An exception in a delta vector holds a difference, so it is patched before the prefix sum.

  @Test
  public void deltaVectorWithExceptionsRoundTrips() throws Exception {
    int[] values = monotoneInts(1024, 100_000, 3);
    for (int i = 500; i < values.length; i++) {
      values[i] += 40_000_000; // one difference far outside the cluster
    }

    byte[] page = intPage(values, 1024, true);
    assertThat(intDeltaFlag(page, 0)).as("delta flag").isTrue();
    assertThat(intNumExceptions(page, 0) >= 1)
        .as("the jump is stored as an exception")
        .isTrue();
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void deltaVectorWithExceptionsRoundTripsForLongs() throws Exception {
    long[] values = monotoneLongs(1024, 1_700_000_000_000L, 5);
    for (int i = 700; i < values.length; i++) {
      values[i] += 1L << 45;
    }

    byte[] page = longPage(values, 1024, true);
    assertThat(longDeltaFlag(page, 0)).isTrue();
    assertThat(longNumExceptions(page, 0) >= 1)
        .as("the jump is stored as an exception")
        .isTrue();
    assertLongRoundTrip(values, 1024, true);
  }

  @Test
  public void severalExceptionsInOneDeltaVectorRoundTrip() throws Exception {
    int[] values = monotoneInts(1024, 0, 4);
    int bump = 0;
    for (int i = 0; i < values.length; i++) {
      if (i == 10 || i == 300 || i == 301 || i == 1023) {
        bump += 30_000_000;
      }
      values[i] += bump;
    }
    byte[] page = intPage(values, 1024, true);
    assertThat(intDeltaFlag(page, 0)).isTrue();
    assertThat(intNumExceptions(page, 0) >= 2).isTrue();
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void allVectorSizesRoundTrip() throws Exception {
    for (int log = 3; log <= 12; log++) {
      int vectorSize = 1 << log;
      int[] ints = monotoneInts(1000, 3_000_000, 9);
      long[] longs = monotoneLongs(1000, 9_000_000_000L, 9);
      assertIntRoundTrip(ints, vectorSize, true);
      assertLongRoundTrip(longs, vectorSize, true);
    }
  }

  @Test
  public void partialLastDeltaVectorRoundTrips() throws Exception {
    // 130 values over vectors of 64 leave a last vector of 2, which has its own start value.
    assertIntRoundTrip(monotoneInts(130, 77, 6), 64, true);
    assertLongRoundTrip(monotoneLongs(130, 77L, 6), 64, true);
  }

  @Test
  public void twoValueDeltaVectorRoundTrips() throws Exception {
    assertIntRoundTrip(new int[] {5, 9}, 8, true);
    assertLongRoundTrip(new long[] {5L, 9L}, 8, true);
  }

  @Test
  public void singleValueVectorHasNoDifferenceToTake() throws Exception {
    byte[] page = intPage(new int[] {12345}, 8, true);
    assertThat(intDeltaFlag(page, 0)).isFalse();
    assertIntRoundTrip(new int[] {12345}, 8, true);
  }

  @Test
  public void skipInsideAndAcrossDeltaVectors() throws Exception {
    int[] values = monotoneInts(300, 1_000, 4);
    byte[] page = intPage(values, 64, true);
    assertThat(intDeltaFlag(page, 0)).isTrue();

    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(values.length, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));

    for (int i = 0; i < 10; i++) {
      assertThat(reader.readInteger()).isEqualTo(values[i]);
    }
    reader.skip(45); // stops inside vector 0, resumes inside the same vector
    for (int i = 55; i < 60; i++) {
      assertThat(reader.readInteger()).isEqualTo(values[i]);
    }
    reader.skip(128); // crosses two whole vectors without decoding them
    for (int i = 188; i < 300; i++) {
      assertThat(reader.readInteger()).as("value at " + i).isEqualTo(values[i]);
    }
  }

  @Test
  public void skipOneAtATimeThroughDeltaVectors() throws Exception {
    long[] values = monotoneLongs(200, 50L, 3);
    byte[] page = longPage(values, 32, true);
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(values.length, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < values.length; i++) {
      if (i % 2 == 0) {
        reader.skip();
      } else {
        assertThat(reader.readLong()).isEqualTo(values[i]);
      }
    }
  }

  @Test
  public void planTakesDifferencesForMonotoneLongs() throws Exception {
    long[] values = monotoneLongs(1024, 1_700_000_000_000L, 7);
    PforPlanner.VectorPlan plan =
        PforPlanner.chooseVectorPlanForLong(values, values.length, new long[values.length], true);

    assertThat(plan.delta).isTrue();
    assertThat(plan.startValue).isEqualTo(values[0]);
    assertThat(plan.frameOfReference).isEqualTo(7);
    assertThat(plan.bitWidth).isEqualTo(0);
    assertThat(plan.numExceptions).isEqualTo(1);
  }

  @Test
  public void planKeepsValuesWhenTheModeIsDisabled() throws Exception {
    int[] values = monotoneInts(1024, 1_000_000, 7);
    PforPlanner.VectorPlan plan =
        PforPlanner.chooseVectorPlanForInt(values, values.length, new int[values.length], false);
    assertThat(plan.delta).isFalse();
    assertThat(plan.startValue).isEqualTo(0L);
  }

  @Test
  public void planPaysForTheStartValue() throws Exception {
    // Eight values stepping by 100. Differencing packs them at width 0 with the leading
    // difference patched (48 bits) plus 32 bits for the start value: 80 bits, exactly what
    // the values cost as they stand, so the tie keeps the values.
    int[] shortRun = {0, 100, 200, 300, 400, 500, 600, 700};
    PforPlanner.VectorPlan plan =
        PforPlanner.chooseVectorPlanForInt(shortRun, shortRun.length, new int[shortRun.length], true);
    assertThat(plan.delta).as("8-value plan delta").isFalse();

    // The same step over a whole vector saves far more than it costs.
    int[] longRun = monotoneInts(1024, 0, 100);
    PforPlanner.VectorPlan longPlan =
        PforPlanner.chooseVectorPlanForInt(longRun, longRun.length, new int[longRun.length], true);
    assertThat(longPlan.delta).isTrue();
  }

  // Plain packs this at width 0 with the 624 high values as exceptions. Its one step is a single
  // exception in a delta vector, so width 0 is not the end of the search.
  @Test
  public void planTakesDifferencesOverAWidthZeroPlanWithExceptions() throws Exception {
    int[] values = new int[1024];
    Arrays.fill(values, 400, values.length, 1_000_000_000);
    PforPlanner.VectorPlan plain =
        PforPlanner.chooseVectorPlanForInt(values, values.length, new int[values.length], false);
    assertThat(plain.bitWidth).isEqualTo(0);
    assertThat(plain.numExceptions).isEqualTo(624);

    PforPlanner.VectorPlan plan =
        PforPlanner.chooseVectorPlanForInt(values, values.length, new int[values.length], true);
    assertThat(plan.delta).isTrue();
    assertThat(plan.bitWidth).isEqualTo(0);
    assertThat(plan.numExceptions).isEqualTo(1);
    assertIntRoundTrip(values, 1024, true);
  }

  @Test
  public void planReportsTheCheaperCost() throws Exception {
    int[] values = monotoneInts(1024, 1_000_000, 7);
    PforPlanner.VectorPlan delta =
        PforPlanner.chooseVectorPlanForInt(values, values.length, new int[values.length], true);
    PforPlanner.VectorPlan plain =
        PforPlanner.chooseVectorPlanForInt(values, values.length, new int[values.length], false);
    assertThat(delta.costBits < plain.costBits)
        .as("delta cost " + delta.costBits + " vs plain " + plain.costBits)
        .isTrue();
    // The reported cost carries the start value, so it is what the two modes were
    // compared on rather than the width alone: nothing packed, one exception at 16 bits
    // of position and 32 of value, and the 32-bit start value.
    assertThat(delta.costBits).isEqualTo((16 + 32) + 32L);
  }

  @Test
  public void randomWalksRoundTrip() throws Exception {
    for (long seed = 0; seed < 20; seed++) {
      Random rnd = new Random(seed);
      int count = 1 + rnd.nextInt(3000);
      int vectorSize = 1 << (3 + rnd.nextInt(8));
      int stepRange = 1 << (1 + rnd.nextInt(30));

      int[] ints = new int[count];
      long[] longs = new long[count];
      ints[0] = rnd.nextInt();
      longs[0] = rnd.nextLong();
      for (int i = 1; i < count; i++) {
        ints[i] = ints[i - 1] + rnd.nextInt(stepRange) - stepRange / 2;
        longs[i] = longs[i - 1] + rnd.nextInt(stepRange) - stepRange / 2;
      }

      assertIntRoundTrip(ints, vectorSize, true);
      assertLongRoundTrip(longs, vectorSize, true);
    }
  }

  @Test
  public void enablingTheModeNeverChangesWhatIsRead() throws Exception {
    for (long seed = 100; seed < 110; seed++) {
      Random rnd = new Random(seed);
      int count = 1 + rnd.nextInt(500);
      int[] values = new int[count];
      values[0] = rnd.nextInt(1000);
      for (int i = 1; i < count; i++) {
        values[i] = values[i - 1] + rnd.nextInt(200) - 50;
      }
      int[] withDelta = decodeInts(intPage(values, 128, true), count);
      int[] withoutDelta = decodeInts(intPage(values, 128, false), count);
      for (int i = 0; i < count; i++) {
        assertThat(withDelta[i]).isEqualTo(values[i]);
        assertThat(withoutDelta[i]).isEqualTo(values[i]);
      }
    }
  }

  // The writer-side property, and the path from it to the bytes

  private static final MessageType SCHEMA = MessageTypeParser.parseMessageType("message m { required int32 c; }");

  private static ColumnDescriptor column() {
    return SCHEMA.getColumns().get(0);
  }

  @Test
  public void theModeIsOnByDefault() {
    // Leaving it on cannot make a page larger, because the writer keeps whichever mode
    // costs fewer bits.
    assertThat(ParquetProperties.builder().build().isPforDeltaEnabled(column()))
        .isTrue();
    assertThat(ParquetProperties.DEFAULT_IS_PFOR_DELTA_ENABLED).isTrue();
  }

  @Test
  public void theModeCanBeTurnedOffGloballyAndPerColumn() {
    ParquetProperties off =
        ParquetProperties.builder().withPforDeltaEncoding(false).build();
    assertThat(off.isPforDeltaEnabled(column())).isFalse();

    ParquetProperties offForOneColumn =
        ParquetProperties.builder().withPforDeltaEncoding("c", false).build();
    assertThat(offForOneColumn.isPforDeltaEnabled(column())).isFalse();
  }

  @Test
  public void copyingThePropertiesKeepsTheSetting() {
    ParquetProperties off =
        ParquetProperties.builder().withPforDeltaEncoding(false).build();
    assertThat(ParquetProperties.copy(off).build().isPforDeltaEnabled(column()))
        .isFalse();
  }

  @Test
  public void thePropertyReachesTheBytes() throws Exception {
    int[] values = monotoneInts(1024, 1_000_000, 7);

    byte[] withMode = pforPage(values, true);
    assertThat(intDeltaFlag(withMode, 0)).as("property on, flag set").isTrue();

    byte[] withoutMode = pforPage(values, false);
    assertThat(intDeltaFlag(withoutMode, 0)).as("property off, flag clear").isFalse();

    int[] decoded = decodeInts(withoutMode, values.length);
    for (int i = 0; i < values.length; i++) {
      assertThat(decoded[i]).isEqualTo(values[i]);
    }
  }

  // Goes through the writer factory rather than constructing the PFOR writer directly,
  // so the property is read where a real writer reads it.
  private static byte[] pforPage(int[] values, boolean deltaEnabled) throws Exception {
    ParquetProperties props = ParquetProperties.builder()
        .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
        .withDictionaryEncoding(false)
        .withPforEncoding(true)
        .withPforDeltaEncoding(deltaEnabled)
        .withAllocator(new DirectByteBufferAllocator())
        .build();

    ValuesWriter writer = props.newValuesWriter(column());
    try {
      for (int v : values) {
        writer.writeInteger(v);
      }
      assertThat(writer.getEncoding()).isEqualTo(org.apache.parquet.column.Encoding.PFOR);
      return toBytes(writer.getBytes());
    } finally {
      writer.reset();
      writer.close();
    }
  }

  // A writer never emits a width-0 delta vector with a nonzero frame and no exceptions, because slot 0 of a delta
  // vector holds a zero difference. A reader still has to decode one: every difference is the
  // frame, so value i is the start value plus (i + 1) frames.
  private static ByteBuffer widthZeroDeltaPage(int valueByteWidth, long frame, long start, int count) {
    int info = valueByteWidth == 4 ? PforConstants.INT32_VECTOR_INFO_SIZE : PforConstants.INT64_VECTOR_INFO_SIZE;
    ByteBuffer page = ByteBuffer.allocate(PforConstants.PFOR_HEADER_SIZE + Integer.BYTES + info + valueByteWidth)
        .order(ByteOrder.LITTLE_ENDIAN);
    page.put((byte) PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK);
    page.put((byte) PforConstants.DEFAULT_VECTOR_SIZE_LOG);
    page.put((byte) valueByteWidth);
    page.putInt(count);
    page.putInt(Integer.BYTES); // the one vector starts right after the offset array
    if (valueByteWidth == 4) {
      page.putInt((int) frame);
    } else {
      page.putLong(frame);
    }
    page.put((byte) PforConstants.DELTA_FLAG); // width 0, delta
    page.putShort((short) 0); // no exceptions
    if (valueByteWidth == 4) {
      page.putInt((int) start);
    } else {
      page.putLong(start);
    }
    page.flip();
    return page;
  }

  @Test
  public void widthZeroDeltaVectorWithNonzeroFrameStepsByTheFrame() throws Exception {
    PforValuesReaderForInt ints = new PforValuesReaderForInt();
    ints.initFromPage(10, ByteBufferInputStream.wrap(widthZeroDeltaPage(4, 5, 100, 10)));
    for (int i = 0; i < 10; i++) {
      assertThat(ints.readInteger()).as("int value " + i).isEqualTo(100 + 5 * (i + 1));
    }
    PforValuesReaderForLong longs = new PforValuesReaderForLong();
    longs.initFromPage(10, ByteBufferInputStream.wrap(widthZeroDeltaPage(8, -7, 1L << 40, 10)));
    for (int i = 0; i < 10; i++) {
      assertThat(longs.readLong()).as("long value " + i).isEqualTo((1L << 40) - 7L * (i + 1));
    }
  }
}
