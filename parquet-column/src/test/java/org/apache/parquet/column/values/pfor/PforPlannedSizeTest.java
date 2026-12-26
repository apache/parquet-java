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

import static org.apache.parquet.column.values.pfor.PforTestPages.vectorPos;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Random;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.junit.jupiter.api.Test;

/**
 * The planner's cost for a vector is the size of what the writer stores for it, apart from the
 * vector info and the offset table entry, which are the same for every plan: the packed residuals,
 * the exceptions, the delta start value and the FL_ORDER lane bases. The cost is in bits and every
 * term but the packed residuals is a whole number of bytes, so the vector takes
 * {@code info + ceil(costBits / 8)} bytes.
 */
public class PforPlannedSizeTest {

  private static final int N = 2348;

  private static int vectorBytes(byte[] page, int vector, int vectorCount) {
    int end = vector + 1 < vectorCount ? vectorPos(page, vector + 1) : page.length;
    return end - vectorPos(page, vector);
  }

  private static void assertIntSizes(String name, int[] values, boolean delta, boolean fastLanes, boolean force)
      throws Exception {
    PforConfig.DeltaMode mode = !delta
        ? PforConfig.DeltaMode.DISABLED
        : (fastLanes ? PforConfig.DeltaMode.FASTLANES : PforConfig.DeltaMode.SEQUENTIAL);
    PforValuesWriter.IntPforValuesWriter writer = new PforValuesWriter.IntPforValuesWriter(
        1 << 16, 1 << 20, new HeapByteBufferAllocator(), new PforConfig(mode));
    writer.setForceDelta(force);
    byte[] page = PforTestPages.intPage(writer, values);
    int packingMode = page[0];
    int vectors = (values.length + 1023) / 1024;
    for (int v = 0; v < vectors; v++) {
      int from = v * 1024;
      int len = Math.min(1024, values.length - from);
      int[] vector = Arrays.copyOfRange(values, from, from + len);
      long laneBaseBits = PforFastLanes.fastLanesApplies(packingMode, true, len)
          ? (long) PforFastLanes.STORED_LANE_BASES * Integer.SIZE
          : 0;
      PforPlanner.VectorPlan plan =
          PforPlanner.chooseVectorPlanForInt(vector, len, new int[len], delta, force, laneBaseBits);
      long planned = PforConstants.INT32_VECTOR_INFO_SIZE + (plan.costBits + 7) / 8;
      assertThat((long) vectorBytes(page, v, vectors))
          .as(name + ", vector " + v)
          .isEqualTo(planned);
    }
  }

  private static void assertLongSizes(String name, long[] values, boolean delta, boolean force) throws Exception {
    PforConfig config = new PforConfig(delta ? PforConfig.DeltaMode.SEQUENTIAL : PforConfig.DeltaMode.DISABLED);
    PforValuesWriter.LongPforValuesWriter writer =
        new PforValuesWriter.LongPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), config);
    writer.setForceDelta(force);
    for (long value : values) {
      writer.writeLong(value);
    }
    byte[] page = writer.getBytes().toByteArray();
    writer.close();
    int vectors = (values.length + 1023) / 1024;
    for (int v = 0; v < vectors; v++) {
      int from = v * 1024;
      int len = Math.min(1024, values.length - from);
      long[] vector = Arrays.copyOfRange(values, from, from + len);
      PforPlanner.VectorPlan plan = PforPlanner.chooseVectorPlanForLong(vector, len, new long[len], delta, force);
      long planned = PforConstants.INT64_VECTOR_INFO_SIZE + (plan.costBits + 7) / 8;
      assertThat((long) vectorBytes(page, v, vectors))
          .as(name + ", vector " + v)
          .isEqualTo(planned);
    }
  }

  @Test
  public void plannedSizeMatchesEncodedSize() throws Exception {
    Random random = new Random(41);
    int[] sorted = new int[N];
    int[] random32 = new int[N];
    int[] cluster = new int[N];
    int[] constant = new int[N];
    int x = 1 << 20;
    for (int i = 0; i < N; i++) {
      sorted[i] = x += random.nextInt(7);
      random32[i] = random.nextInt();
      cluster[i] = i % 10 == 0 ? random.nextInt(1_000_000) : 8_000_000 + random.nextInt(8);
    }
    Arrays.fill(constant, 42);
    int[] laneEdges = new int[N];
    x = 1 << 20;
    for (int i = 0; i < N; i++) {
      laneEdges[i] = x += random.nextInt(5) - 2;
    }
    for (int base = 0; base < 2048; base += 1024) {
      laneEdges[base] = 5;
      laneEdges[base + 31] = -9_000_000;
      laneEdges[base + 32] = 77;
    }

    int[][] columns = {sorted, random32, cluster, constant, laneEdges};
    String[] names = {"sorted", "random", "cluster", "constant", "lane edges"};
    for (int c = 0; c < columns.length; c++) {
      assertIntSizes(names[c] + ", values only", columns[c], false, false, false);
      assertIntSizes(names[c] + ", delta chosen per vector", columns[c], true, false, false);
      assertIntSizes(names[c] + ", delta forced", columns[c], true, false, true);
      assertIntSizes(names[c] + ", FL_ORDER chosen per vector", columns[c], true, true, false);
      assertIntSizes(names[c] + ", FL_ORDER forced", columns[c], true, true, true);
    }

    long[] longSorted = new long[N];
    long[] longRandom = new long[N];
    long[] longConstant = new long[N];
    long y = 1L << 40;
    for (int i = 0; i < N; i++) {
      longSorted[i] = y += random.nextInt(1000);
      longRandom[i] = random.nextLong();
    }
    Arrays.fill(longConstant, -7L);
    assertLongSizes("long sorted, values only", longSorted, false, false);
    assertLongSizes("long sorted, delta forced", longSorted, true, true);
    assertLongSizes("long random, delta chosen", longRandom, true, false);
    assertLongSizes("long constant", longConstant, true, false);
  }
}
