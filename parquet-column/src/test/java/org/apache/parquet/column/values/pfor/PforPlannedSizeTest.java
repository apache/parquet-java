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

import java.util.Arrays;
import java.util.Random;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.junit.jupiter.api.Test;

/**
 * The planned cost of a vector is the size of what the writer stores for it, apart from the vector
 * info and the offset table entry, which are the same for every plan. The cost is in bits and every
 * term but the packed residuals is a whole number of bytes, so the vector takes
 * {@code info + ceil(costBits / 8)} bytes.
 */
public class PforPlannedSizeTest {

  private static final int N = 2348;

  private static int intLE(byte[] page, int pos) {
    return (page[pos] & 0xFF)
        | ((page[pos + 1] & 0xFF) << 8)
        | ((page[pos + 2] & 0xFF) << 16)
        | ((page[pos + 3] & 0xFF) << 24);
  }

  // Offsets count from the start of the offset array, which follows the 7-byte header.
  private static int vectorBytes(byte[] page, int vector, int vectorCount) {
    int offsets = PforConstants.PFOR_HEADER_SIZE;
    int start = intLE(page, offsets + vector * Integer.BYTES);
    int end =
        vector + 1 < vectorCount ? intLE(page, offsets + (vector + 1) * Integer.BYTES) : page.length - offsets;
    return end - start;
  }

  private static void assertIntSizes(String name, int[] values, boolean delta) throws Exception {
    PforConfig config = new PforConfig(delta ? PforConfig.DeltaMode.SEQUENTIAL : PforConfig.DeltaMode.DISABLED);
    PforValuesWriter.IntPforValuesWriter writer =
        new PforValuesWriter.IntPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), config);
    for (int value : values) {
      writer.writeInteger(value);
    }
    byte[] page = writer.getBytes().toByteArray();
    writer.close();
    int vectors = (values.length + 1023) / 1024;
    for (int v = 0; v < vectors; v++) {
      int from = v * 1024;
      int len = Math.min(1024, values.length - from);
      int[] vector = Arrays.copyOfRange(values, from, from + len);
      PforPlanner.VectorPlan plan = PforPlanner.chooseVectorPlanForInt(vector, len, new int[len], delta);
      long planned = PforConstants.INT32_VECTOR_INFO_SIZE + (plan.costBits + 7) / 8;
      assertThat((long) vectorBytes(page, v, vectors))
          .as(name + ", vector " + v)
          .isEqualTo(planned);
    }
  }

  private static void assertLongSizes(String name, long[] values, boolean delta) throws Exception {
    PforConfig config = new PforConfig(delta ? PforConfig.DeltaMode.SEQUENTIAL : PforConfig.DeltaMode.DISABLED);
    PforValuesWriter.LongPforValuesWriter writer =
        new PforValuesWriter.LongPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), config);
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
      PforPlanner.VectorPlan plan = PforPlanner.chooseVectorPlanForLong(vector, len, new long[len], delta);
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
    int[][] columns = {sorted, random32, cluster, constant};
    String[] names = {"sorted", "random", "cluster", "constant"};
    for (int c = 0; c < columns.length; c++) {
      assertIntSizes(names[c] + ", values only", columns[c], false);
      assertIntSizes(names[c] + ", delta chosen per vector", columns[c], true);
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
    assertLongSizes("long sorted, values only", longSorted, false);
    assertLongSizes("long sorted, delta chosen", longSorted, true);
    assertLongSizes("long random, delta chosen", longRandom, true);
    assertLongSizes("long constant", longConstant, true);
  }
}
