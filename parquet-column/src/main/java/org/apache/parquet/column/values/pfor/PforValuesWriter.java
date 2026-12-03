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

import static org.apache.parquet.column.values.pfor.PforConstants.*;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.CapacityByteArrayOutputStream;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.column.values.bitpacking.BytePackerForLong;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.column.values.fastlanes.FastLanes;
import org.apache.parquet.column.values.fastlanes.FastLanesKernels;

/**
 * Writes PFOR pages for INT32 and INT64 columns; the layout is described in {@link PforConstants}.
 * Values are buffered one vector at a time and each full vector is encoded as it fills;
 * {@link #getBytes()} encodes the last, partial vector and assembles the page. {@link PforPlanner}
 * chooses each vector's frame, width and delta mode. In packing mode 1, which only the INT32 writer
 * uses, delta vectors of full blocks are stored as described in {@link PforFastLanes}.
 */
public abstract class PforValuesWriter extends ValuesWriter {

  final int vectorSize;
  private final int logVectorSize;
  final boolean deltaEnabled;
  boolean forceDelta;

  private final CapacityByteArrayOutputStream encodedVectors;
  private final byte[] littleEndianBytes = new byte[Long.BYTES];
  private int[] vectorByteSizes = new int[16];
  private int numVectors;
  private int totalCount;

  int bufferCount;

  PforValuesWriter(
      int initialCapacity, int pageSize, ByteBufferAllocator allocator, int vectorSize, boolean deltaEnabled) {
    this.vectorSize = PforConstants.validateVectorSize(vectorSize);
    this.deltaEnabled = deltaEnabled;
    this.logVectorSize = Integer.numberOfTrailingZeros(vectorSize);
    this.encodedVectors = new CapacityByteArrayOutputStream(initialCapacity, pageSize, allocator);
  }

  abstract void encodeVector(int vectorLen);

  /** 4 for INT32, 8 for INT64. */
  abstract int valueByteWidth();

  abstract long vectorBufferBytes();

  int packingMode() {
    return PFOR_PACKING_MODE_FOR_BIT_PACK;
  }

  /**
   * Takes the delta mode for every vector, whatever it costs. The vectors are delta vectors in the
   * page's packing mode. For tests and benchmarks; no writer option sets it. It is public because the golden-page test in parquet-hadoop calls it.
   */
  public void setForceDelta(boolean forceDelta) {
    this.forceDelta = forceDelta;
  }

  @Override
  public Encoding getEncoding() {
    return Encoding.PFOR;
  }

  final void valueBuffered() {
    bufferCount++;
    totalCount++;
    if (bufferCount == vectorSize) {
      flushVector();
    }
  }

  private void flushVector() {
    long start = encodedVectors.size();
    encodeVector(bufferCount);
    if (numVectors == vectorByteSizes.length) {
      vectorByteSizes = Arrays.copyOf(vectorByteSizes, 2 * numVectors);
    }
    vectorByteSizes[numVectors++] = (int) (encodedVectors.size() - start);
    bufferCount = 0;
  }

  final void putByte(int value) {
    encodedVectors.write(value);
  }

  final void putBytes(byte[] bytes, int length) {
    encodedVectors.write(bytes, 0, length);
  }

  final void putShortLE(int value) {
    littleEndianBytes[0] = (byte) value;
    littleEndianBytes[1] = (byte) (value >>> 8);
    encodedVectors.write(littleEndianBytes, 0, Short.BYTES);
  }

  final void putIntLE(int value) {
    for (int i = 0; i < Integer.BYTES; i++) {
      littleEndianBytes[i] = (byte) (value >>> (8 * i));
    }
    encodedVectors.write(littleEndianBytes, 0, Integer.BYTES);
  }

  final void putLongLE(long value) {
    for (int i = 0; i < Long.BYTES; i++) {
      littleEndianBytes[i] = (byte) (value >>> (8 * i));
    }
    encodedVectors.write(littleEndianBytes, 0, Long.BYTES);
  }

  @Override
  public long getBufferedSize() {
    if (totalCount == 0) {
      return 0;
    }
    // Header and one offset per vector, including the vector still buffered.
    int vectors = numVectors + (bufferCount > 0 ? 1 : 0);
    return PFOR_HEADER_SIZE
        + (long) vectors * Integer.BYTES
        + encodedVectors.size()
        + (long) bufferCount * valueByteWidth();
  }

  @Override
  public BytesInput getBytes() {
    if (bufferCount > 0) {
      flushVector();
    }

    ByteBuffer header = ByteBuffer.allocate(PFOR_HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN);
    header.put((byte) packingMode());
    header.put((byte) logVectorSize);
    header.put((byte) valueByteWidth());
    header.putInt(totalCount);
    if (totalCount == 0) {
      return BytesInput.from(header.array());
    }

    int offsetArraySize = numVectors * Integer.BYTES;
    ByteBuffer offsets = ByteBuffer.allocate(offsetArraySize).order(ByteOrder.LITTLE_ENDIAN);
    int currentOffset = offsetArraySize;
    for (int v = 0; v < numVectors; v++) {
      offsets.putInt(currentOffset);
      currentOffset += vectorByteSizes[v];
    }
    return BytesInput.concat(
        BytesInput.from(header.array()), BytesInput.from(offsets.array()), BytesInput.from(encodedVectors));
  }

  @Override
  public void reset() {
    bufferCount = 0;
    totalCount = 0;
    numVectors = 0;
    encodedVectors.reset();
  }

  @Override
  public void close() {
    encodedVectors.close();
  }

  @Override
  public long getAllocatedSize() {
    return vectorBufferBytes() + (long) vectorByteSizes.length * Integer.BYTES + encodedVectors.getCapacity();
  }

  @Override
  public String memUsageString(String prefix) {
    return String.format(
        "%s %s %d values, %d bytes allocated",
        prefix, getClass().getSimpleName(), totalCount, getAllocatedSize());
  }

  public static class IntPforValuesWriter extends PforValuesWriter {
    private final int[] vectorBuffer;
    private final int[] residualsBuffer;
    private final int[] deltaScratch;
    private final short[] exceptionPositions;
    private final int[] exceptionValues;
    private final byte[] packedGroup = new byte[Integer.SIZE];
    private final int[] paddedGroup = new int[8];

    private final int packingMode;
    // Allocated only when the page's packing mode is 1.
    private final int[] fastLanesGrid;
    private final int[] laneBases;
    private final int[] packedWords;

    /**
     * @param deltaEnabled whether a vector may be encoded as the differences between its values
     * @param fastLanesDeltaEnabled store each delta vector of one full block in FL_ORDER, which adds
     *     31 32-bit lane bases (124 bytes) after its start value. With the delta mode enabled too
     *     and 1024-value vectors, every page declares packing mode 1, including a page that holds no
     *     FL_ORDER vector, so a reader that predates packing mode 1 rejects every page this writer
     *     produces.
     */
    public IntPforValuesWriter(
        int initialCapacity,
        int pageSize,
        ByteBufferAllocator allocator,
        boolean deltaEnabled,
        boolean fastLanesDeltaEnabled) {
      this(initialCapacity, pageSize, allocator, DEFAULT_VECTOR_SIZE, deltaEnabled, fastLanesDeltaEnabled);
    }

    IntPforValuesWriter(
        int initialCapacity,
        int pageSize,
        ByteBufferAllocator allocator,
        int vectorSize,
        boolean deltaEnabled,
        boolean fastLanesDeltaEnabled) {
      super(initialCapacity, pageSize, allocator, vectorSize, deltaEnabled);
      this.vectorBuffer = new int[vectorSize];
      this.residualsBuffer = new int[vectorSize];
      this.deltaScratch = new int[vectorSize];
      this.exceptionPositions = new short[vectorSize];
      this.exceptionValues = new int[vectorSize];
      boolean fastLanesPage =
          fastLanesDeltaEnabled && deltaEnabled && PforFastLanes.pageCanUseFastLanes(vectorSize);
      this.packingMode = fastLanesPage ? PFOR_PACKING_MODE_FASTLANES_DELTA : PFOR_PACKING_MODE_FOR_BIT_PACK;
      this.fastLanesGrid = fastLanesPage ? new int[FastLanes.BLOCK_SIZE] : null;
      this.laneBases = fastLanesPage ? new int[FastLanes.LANES] : null;
      this.packedWords = fastLanesPage ? new int[FastLanes.BLOCK_SIZE] : null;
    }

    @Override
    public void writeInteger(int v) {
      vectorBuffer[bufferCount] = v;
      valueBuffered();
    }

    @Override
    void encodeVector(int vectorLen) {
      // The lane bases are charged to the delta mode.
      long laneBaseBits = PforFastLanes.fastLanesApplies(packingMode, true, vectorLen)
          ? (long) PforFastLanes.STORED_LANE_BASES * Integer.SIZE
          : 0;
      PforPlanner.VectorPlan plan = PforPlanner.chooseVectorPlanForInt(
          vectorBuffer, vectorLen, deltaScratch, deltaEnabled, forceDelta, laneBaseBits);
      boolean useFlOrder = PforFastLanes.fastLanesApplies(packingMode, plan.delta, vectorLen);

      // A delta vector works on the differences the plan left in deltaScratch; its first value is
      // the start value. In FL_ORDER the differences are transposed first, so exception positions
      // are FL_ORDER positions.
      int[] source = plan.delta ? deltaScratch : vectorBuffer;
      if (useFlOrder) {
        PforFastLanes.encodeDelta(vectorBuffer, deltaScratch, fastLanesGrid, laneBases);
        source = fastLanesGrid;
      }
      int frameOfReference = (int) plan.frameOfReference;
      int bitWidth = plan.bitWidth;
      int numExceptions = plan.numExceptions;
      for (int i = 0; i < vectorLen; i++) {
        residualsBuffer[i] = source[i] - frameOfReference;
      }

      // The scan runs even when the plan expects none, so a missed exception fails below instead of
      // being truncated by the packer. A width of 32 fits every residual.
      int found = 0;
      if (bitWidth < 32) {
        int mask = (1 << bitWidth) - 1;
        for (int i = 0; i < vectorLen; i++) {
          if (Integer.compareUnsigned(residualsBuffer[i], mask) > 0) {
            exceptionPositions[found] = (short) i;
            // In a delta vector this is the difference; the reader patches it in before summing.
            exceptionValues[found] = source[i];
            found++;
            residualsBuffer[i] = 0;
          }
        }
      }
      // The header carries the plan's count, so a different count would make the page unreadable.
      if (found != numExceptions) {
        throw new IllegalStateException(
            "PFOR plan counted " + numExceptions + " exceptions but the vector has " + found);
      }

      putIntLE(frameOfReference);
      putByte(bitWidth | (plan.delta ? DELTA_FLAG : 0));
      putShortLE(numExceptions);
      if (plan.delta) {
        putIntLE((int) plan.startValue);
      }
      if (useFlOrder) {
        for (int l = 1; l < FastLanes.LANES; l++) {
          putIntLE(laneBases[l]);
        }
      }
      if (bitWidth > 0) {
        if (useFlOrder) {
          packFastLanesBlock(bitWidth);
        } else {
          packResiduals(vectorLen, bitWidth);
        }
      }
      for (int e = 0; e < numExceptions; e++) {
        putShortLE(exceptionPositions[e]);
      }
      for (int e = 0; e < numExceptions; e++) {
        putIntLE(exceptionValues[e]);
      }
    }

    private void packFastLanesBlock(int bitWidth) {
      FastLanesKernels.packBlock(bitWidth, residualsBuffer, packedWords);
      for (int i = 0; i < bitWidth * FastLanes.LANES; i++) {
        putIntLE(packedWords[i]);
      }
    }

    private void packResiduals(int count, int bitWidth) {
      BytePacker packer = Packer.LITTLE_ENDIAN.newBytePacker(bitWidth);
      int numFullGroups = count / 8;
      for (int g = 0; g < numFullGroups; g++) {
        packer.pack8Values(residualsBuffer, g * 8, packedGroup, 0);
        putBytes(packedGroup, bitWidth);
      }
      int remaining = count % 8;
      if (remaining > 0) {
        Arrays.fill(paddedGroup, 0);
        System.arraycopy(residualsBuffer, numFullGroups * 8, paddedGroup, 0, remaining);
        packer.pack8Values(paddedGroup, 0, packedGroup, 0);
        putBytes(packedGroup, (count * bitWidth + 7) / 8 - numFullGroups * bitWidth);
      }
    }

    @Override
    int valueByteWidth() {
      return INT32_VALUE_BYTE_WIDTH;
    }

    @Override
    int packingMode() {
      return packingMode;
    }

    @Override
    long vectorBufferBytes() {
      long bytes =
          (long) (vectorBuffer.length + residualsBuffer.length + deltaScratch.length + exceptionValues.length)
                  * Integer.BYTES
              + (long) exceptionPositions.length * Short.BYTES;
      if (fastLanesGrid != null) {
        bytes += (long) (fastLanesGrid.length + laneBases.length + packedWords.length) * Integer.BYTES;
      }
      return bytes;
    }
  }

  public static class LongPforValuesWriter extends PforValuesWriter {
    private final long[] vectorBuffer;
    private final long[] residualsBuffer;
    private final long[] deltaScratch;
    private final short[] exceptionPositions;
    private final long[] exceptionValues;
    private final byte[] packedGroup = new byte[Long.SIZE];
    private final long[] paddedGroup = new long[8];

    public LongPforValuesWriter(
        int initialCapacity, int pageSize, ByteBufferAllocator allocator, boolean deltaEnabled) {
      this(initialCapacity, pageSize, allocator, DEFAULT_VECTOR_SIZE, deltaEnabled);
    }

    LongPforValuesWriter(
        int initialCapacity,
        int pageSize,
        ByteBufferAllocator allocator,
        int vectorSize,
        boolean deltaEnabled) {
      super(initialCapacity, pageSize, allocator, vectorSize, deltaEnabled);
      this.vectorBuffer = new long[vectorSize];
      this.residualsBuffer = new long[vectorSize];
      this.deltaScratch = new long[vectorSize];
      this.exceptionPositions = new short[vectorSize];
      this.exceptionValues = new long[vectorSize];
    }

    @Override
    public void writeLong(long v) {
      vectorBuffer[bufferCount] = v;
      valueBuffered();
    }

    @Override
    void encodeVector(int vectorLen) {
      PforPlanner.VectorPlan plan = PforPlanner.chooseVectorPlanForLong(
          vectorBuffer, vectorLen, deltaScratch, deltaEnabled, forceDelta);

      // A delta vector works on the differences the plan left in deltaScratch; its first value is
      // the start value.
      long[] source = plan.delta ? deltaScratch : vectorBuffer;
      long frameOfReference = plan.frameOfReference;
      int bitWidth = plan.bitWidth;
      int numExceptions = plan.numExceptions;
      for (int i = 0; i < vectorLen; i++) {
        residualsBuffer[i] = source[i] - frameOfReference;
      }

      // The scan runs even when the plan expects none, so a missed exception fails below instead of
      // being truncated by the packer. A width of 64 fits every residual.
      int found = 0;
      if (bitWidth < 64) {
        long mask = (1L << bitWidth) - 1L;
        for (int i = 0; i < vectorLen; i++) {
          if (Long.compareUnsigned(residualsBuffer[i], mask) > 0) {
            exceptionPositions[found] = (short) i;
            // In a delta vector this is the difference; the reader patches it in before summing.
            exceptionValues[found] = source[i];
            found++;
            residualsBuffer[i] = 0;
          }
        }
      }
      // The header carries the plan's count, so a different count would make the page unreadable.
      if (found != numExceptions) {
        throw new IllegalStateException(
            "PFOR plan counted " + numExceptions + " exceptions but the vector has " + found);
      }

      putLongLE(frameOfReference);
      putByte(bitWidth | (plan.delta ? DELTA_FLAG : 0));
      putShortLE(numExceptions);
      if (plan.delta) {
        putLongLE(plan.startValue);
      }
      if (bitWidth > 0) {
        packResiduals(vectorLen, bitWidth);
      }
      for (int e = 0; e < numExceptions; e++) {
        putShortLE(exceptionPositions[e]);
      }
      for (int e = 0; e < numExceptions; e++) {
        putLongLE(exceptionValues[e]);
      }
    }

    private void packResiduals(int count, int bitWidth) {
      BytePackerForLong packer = Packer.LITTLE_ENDIAN.newBytePackerForLong(bitWidth);
      int numFullGroups = count / 8;
      for (int g = 0; g < numFullGroups; g++) {
        packer.pack8Values(residualsBuffer, g * 8, packedGroup, 0);
        putBytes(packedGroup, bitWidth);
      }
      int remaining = count % 8;
      if (remaining > 0) {
        Arrays.fill(paddedGroup, 0L);
        System.arraycopy(residualsBuffer, numFullGroups * 8, paddedGroup, 0, remaining);
        packer.pack8Values(paddedGroup, 0, packedGroup, 0);
        putBytes(packedGroup, (count * bitWidth + 7) / 8 - numFullGroups * bitWidth);
      }
    }

    @Override
    int valueByteWidth() {
      return INT64_VALUE_BYTE_WIDTH;
    }

    @Override
    long vectorBufferBytes() {
      return (long) (vectorBuffer.length + residualsBuffer.length + deltaScratch.length + exceptionValues.length)
              * Long.BYTES
          + (long) exceptionPositions.length * Short.BYTES;
    }
  }
}
