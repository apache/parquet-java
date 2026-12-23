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

import static org.apache.parquet.column.values.pfor.PforTestPages.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.internal.column.values.fastlanes.FastLanes;
import org.apache.parquet.internal.column.values.fastlanes.FastLanesKernels;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.jupiter.api.Test;

/** Delta vectors stored in FastLanes' FL_ORDER, in packing mode 1. */
public class PforFastLanesDeltaTest {

  // Two full vectors and a partial one, which stays sequential.
  private static final int N = 2348;

  // Where the first vector's fields sit in a one-vector INT32 page.
  private static final int FIRST_VECTOR = PforConstants.PFOR_HEADER_SIZE + Integer.BYTES;
  private static final int LANE_BASES_AT =
      FIRST_VECTOR + PforConstants.INT32_VECTOR_INFO_SIZE + PforConstants.INT32_VALUE_BYTE_WIDTH;
  private static final int PAYLOAD_AT = LANE_BASES_AT + PforFastLanes.STORED_LANE_BASES * Integer.BYTES;

  private static Map<String, int[]> columns() {
    Map<String, int[]> c = new LinkedHashMap<>();
    Random random = new Random(17);
    int[] v = new int[N];
    int x = 1000;
    for (int i = 0; i < N; i++) {
      v[i] = x += random.nextInt(7);
    }
    c.put("sorted", v);
    v = new int[N];
    x = 0;
    for (int i = 0; i < N; i++) {
      v[i] = x += random.nextInt(2001) - 1000;
    }
    c.put("random walk", v);
    v = new int[N];
    for (int i = 0; i < N; i++) {
      v[i] = (i * 37) % 1000;
    }
    c.put("sawtooth", v);
    v = new int[N];
    for (int i = 0; i < N; i++) {
      v[i] = 100000 - 3 * i;
    }
    c.put("descending", v);
    v = new int[N];
    for (int i = 0; i < N; i++) {
      v[i] = random.nextInt();
    }
    c.put("full range", v);
    c.put("constant", new int[N]);
    return c;
  }

  private static byte[] page(int[] values, boolean deltaEnabled, boolean fastLanesDeltaEnabled, boolean forceDelta)
      throws Exception {
    PforConfig.DeltaMode mode = !deltaEnabled
        ? PforConfig.DeltaMode.DISABLED
        : (fastLanesDeltaEnabled ? PforConfig.DeltaMode.FASTLANES : PforConfig.DeltaMode.SEQUENTIAL);
    PforValuesWriter.IntPforValuesWriter writer = new PforValuesWriter.IntPforValuesWriter(
        1 << 16, 1 << 20, new HeapByteBufferAllocator(), 1024, new PforConfig(mode));
    writer.setForceDelta(forceDelta);
    return intPage(writer, values);
  }

  @Test
  public void roundTripsAndAddsTheLaneBases() throws Exception {
    for (Map.Entry<String, int[]> e : columns().entrySet()) {
      for (boolean force : new boolean[] {false, true}) {
        byte[] page = page(e.getValue(), true, true, force);
        assertThat((int) page[0]).isEqualTo(PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA);
        assertThat(decodeInts(page, N)).as(e.getKey()).isEqualTo(e.getValue());
      }
      // The two full vectors carry 31 bases each; the tail vector is sequential in both pages.
      byte[] sequential = page(e.getValue(), true, false, true);
      byte[] fastLanes = page(e.getValue(), true, true, true);
      assertThat((int) sequential[0]).isEqualTo(PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK);
      assertThat(fastLanes.length)
          .as(e.getKey())
          .isEqualTo(sequential.length + 2 * PforFastLanes.STORED_LANE_BASES * Integer.BYTES);
    }
  }

  @Test
  public void payloadMatchesTheLayoutDefinition() throws Exception {
    int[] v = new int[1024];
    int[] deltas = new int[1024];
    Random random = new Random(31);
    v[0] = 1 << 20;
    for (int i = 1; i < v.length; i++) {
      deltas[i] = random.nextInt(1 << 9);
      v[i] = v[i - 1] + deltas[i];
    }
    byte[] page = page(v, true, true, true);
    assertThat(numExceptions(page, 0, PforConstants.INT32_VECTOR_INFO_SIZE)).isZero();
    int frame = intLE(page, FIRST_VECTOR);
    int width = bitWidthByte(page, 0, PforConstants.INT32_VECTOR_INFO_SIZE) & PforConstants.BIT_WIDTH_MASK;

    int[] residuals = new int[1024];
    for (int i = 0; i < residuals.length; i++) {
      residuals[i] = deltas[i] - frame;
    }
    int[] grid = new int[1024];
    int[] expected = new int[1024];
    FastLanes.transpose(residuals, grid);
    FastLanesKernels.packBlock(width, grid, expected);
    for (int i = 0; i < 32 * width; i++) {
      assertThat(intLE(page, PAYLOAD_AT + i * Integer.BYTES))
          .as("word " + i)
          .isEqualTo(expected[i]);
    }
    assertThat(page.length).isEqualTo(PAYLOAD_AT + 128 * width);
  }

  /**
   * With v[0], v[31] and v[32] far from their neighbors, step 1 and step 31 of lane 0 and step 0
   * of lane 16 are exceptions. Step 31 is in row 31 and step 0 in row 0.
   */
  @Test
  public void exceptionsInTheFirstAndLastRowOfALane() throws Exception {
    int[] v = new int[1024];
    Random random = new Random(23);
    int x = 1 << 20;
    for (int i = 0; i < v.length; i++) {
      v[i] = x += random.nextInt(5) - 2;
    }
    v[0] = 5;
    v[31] = -9000000;
    v[32] = 77;
    byte[] page = page(v, true, true, true);
    ByteBuffer b = ByteBuffer.wrap(page).order(ByteOrder.LITTLE_ENDIAN);
    int width = bitWidthByte(page, 0, PforConstants.INT32_VECTOR_INFO_SIZE) & PforConstants.BIT_WIDTH_MASK;
    int exceptions = numExceptions(page, 0, PforConstants.INT32_VECTOR_INFO_SIZE);
    int positions = PAYLOAD_AT + 128 * width;
    Set<Integer> slots = new HashSet<>();
    for (int e = 0; e < exceptions; e++) {
      slots.add(b.getShort(positions + 2 * e) & 0xFFFF);
    }
    assertThat(slots).contains(31 * 32, 16);
    assertThat(decodeInts(page, v.length)).isEqualTo(v);
  }

  // A width-0 vector has no packed words, so each lane steps by the frame from its base: file index
  // runStart(l) + k holds bases[l] + (k + 1) * frame. Writers do not emit this; readers must decode it.
  @Test
  public void widthZeroWithANonzeroFrame() throws Exception {
    int[] bases = new int[FastLanes.LANES];
    Random random = new Random(29);
    for (int l = 0; l < bases.length; l++) {
      bases[l] = random.nextInt(1_000_000);
    }
    int frame = -3;
    ByteBuffer page = ByteBuffer.allocate(PAYLOAD_AT).order(ByteOrder.LITTLE_ENDIAN);
    page.put((byte) PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA);
    page.put((byte) PforConstants.DEFAULT_VECTOR_SIZE_LOG);
    page.put((byte) PforConstants.INT32_VALUE_BYTE_WIDTH);
    page.putInt(1024);
    page.putInt(Integer.BYTES); // the one vector starts right after the offset array
    page.putInt(frame);
    page.put((byte) PforConstants.DELTA_FLAG); // width 0, delta
    page.putShort((short) 0); // no exceptions
    page.putInt(bases[0]); // the start value is lane 0's base
    for (int l = 1; l < bases.length; l++) {
      page.putInt(bases[l]);
    }
    int[] decoded = decodeInts(page.array(), 1024);
    for (int l = 0; l < bases.length; l++) {
      for (int k = 0; k < 32; k++) {
        assertThat(decoded[FastLanes.runStart(l) + k])
            .as("lane " + l + " step " + k)
            .isEqualTo(bases[l] + frame * (k + 1));
      }
    }
  }

  @Test
  public void withDeltaOffThePageIsSequential() throws Exception {
    // Without the delta mode the page is identical to a sequential page, header included.
    int[] values = columns().get("full range");
    byte[] sequential = page(values, false, false, false);
    byte[] fastLanes = page(values, false, true, false);
    assertThat((int) fastLanes[0]).isEqualTo(PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK);
    assertThat(fastLanes).isEqualTo(sequential);
  }

  @Test
  public void withDeltaOnThePageDeclaresTheMode() throws Exception {
    // The writer fixes the packing mode before it sees the values, so a page with no delta vector
    // still declares mode 1.
    int[] values = columns().get("full range");
    byte[] page = page(values, true, true, false);
    for (int v = 0; v < 3; v++) {
      assertThat(bitWidthByte(page, v, PforConstants.INT32_VECTOR_INFO_SIZE) & PforConstants.DELTA_FLAG)
          .as("vector " + v)
          .isZero();
    }
    assertThat((int) page[0]).isEqualTo(PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA);
    assertThat(decodeInts(page, N)).isEqualTo(values);
  }

  @Test
  public void int64PagesStaySequential() throws Exception {
    long[] values = new long[1024];
    for (int i = 0; i < values.length; i++) {
      values[i] = 3L * i;
    }
    byte[] page = longPage(1024, values);
    assertThat((int) page[0]).isEqualTo(PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK);
    assertThat(bitWidthByte(page, 0, PforConstants.INT64_VECTOR_INFO_SIZE) & PforConstants.DELTA_FLAG)
        .isNotZero();
  }

  @Test
  public void otherVectorSizesStaySequential() throws Exception {
    PforValuesWriter.IntPforValuesWriter writer = new PforValuesWriter.IntPforValuesWriter(
        1 << 16, 1 << 20, new HeapByteBufferAllocator(), 256, new PforConfig(PforConfig.DeltaMode.FASTLANES));
    writer.setForceDelta(true);
    byte[] page = intPage(writer, columns().get("sorted"));
    assertThat((int) page[0]).isEqualTo(PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK);
  }

  @Test
  public void plainVectorsAndTheTailStaySequential() throws Exception {
    // A delta vector, a plain vector of random values, then a delta tail of 300 values.
    int[] values = columns().get("sorted").clone();
    Random random = new Random(37);
    for (int i = 1024; i < 2048; i++) {
      values[i] = random.nextInt();
    }
    byte[] sequential = page(values, true, false, false);
    byte[] fastLanes = page(values, true, true, false);
    int[] deltaFlags = {PforConstants.DELTA_FLAG, 0, PforConstants.DELTA_FLAG};
    for (int v = 0; v < 3; v++) {
      assertThat(bitWidthByte(fastLanes, v, PforConstants.INT32_VECTOR_INFO_SIZE) & PforConstants.DELTA_FLAG)
          .as("vector " + v)
          .isEqualTo(deltaFlags[v]);
    }
    // Only vector 0 is in FL_ORDER, so vectors 1 and 2 are the same bytes in both pages.
    assertThat(fastLanes.length).isEqualTo(sequential.length + PforFastLanes.STORED_LANE_BASES * Integer.BYTES);
    assertThat(Arrays.copyOfRange(fastLanes, vectorPos(fastLanes, 1), fastLanes.length))
        .isEqualTo(Arrays.copyOfRange(sequential, vectorPos(sequential, 1), sequential.length));
    assertThat(decodeInts(fastLanes, N)).isEqualTo(values);
  }

  @Test
  public void rejectsModeOneWithEightByteValues() throws Exception {
    long[] values = new long[1024];
    for (int i = 0; i < values.length; i++) {
      values[i] = i;
    }
    byte[] page = longPage(1024, values);
    page[0] = (byte) PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA;
    assertThatThrownBy(() -> decodeLongs(page, 1024))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("needs 1024-value int vectors");
  }

  @Test
  public void rejectsModeOneWithAnotherVectorSize() throws Exception {
    int[] values = columns().get("sorted");
    byte[] page = intPage(256, values);
    page[0] = (byte) PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA;
    assertThatThrownBy(() -> decodeInts(page, values.length))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("needs 1024-value int vectors")
        .hasMessageContaining("log vector size 8");
  }

  @Test
  public void rejectsTruncatedLaneBases() throws Exception {
    byte[] page = page(Arrays.copyOf(columns().get("sorted"), 1024), true, true, true);
    byte[] cut = Arrays.copyOf(page, LANE_BASES_AT + 10);
    assertThatThrownBy(() -> decodeInts(cut, 1024))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("lane bases");
  }

  // The scratch for FL_ORDER vectors is allocated in packing mode 1 only.
  @Test
  public void onlyTheFastLanesModeAllocatesItsScratch() {
    PforValuesWriter.IntPforValuesWriter sequential = new PforValuesWriter.IntPforValuesWriter(
        1024, 1024, new HeapByteBufferAllocator(), 1024, new PforConfig(PforConfig.DeltaMode.SEQUENTIAL));
    PforValuesWriter.IntPforValuesWriter fastLanes = new PforValuesWriter.IntPforValuesWriter(
        1024, 1024, new HeapByteBufferAllocator(), 1024, new PforConfig(PforConfig.DeltaMode.FASTLANES));
    long scratch = (long) (2 * FastLanes.BLOCK_SIZE + FastLanes.LANES) * Integer.BYTES;
    assertThat(fastLanes.getAllocatedSize()).isEqualTo(sequential.getAllocatedSize() + scratch);
    sequential.close();
    fastLanes.close();
  }
}
