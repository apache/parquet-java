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
import java.util.Arrays;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.internal.column.values.fastlanes.FastLanes;
import org.apache.parquet.internal.column.values.fastlanes.FastLanesKernels;
import org.apache.parquet.io.ParquetDecodingException;

/**
 * PFOR values reader for INT32 type with lazy per-vector decoding.
 */
public final class PforValuesReaderForInt extends PforValuesReader {

  private int[] decodedValues;

  private int[] residualsBuffer;
  private int[] excPositionsBuffer;
  private final byte[] unpackPadBuf = new byte[Integer.SIZE]; // one group of 8 values at 32 bits
  private final int[] unpackTempBuf = new int[8];

  // Scratch for the vectors stored in FL_ORDER, allocated for packing mode 1 pages only.
  private int[] laneBases;
  private int[] fastLanesGrid;
  private int[] packedWords;

  public PforValuesReaderForInt() {
    super(INT32_VALUE_BYTE_WIDTH);
  }

  @Override
  void allocateDecodedBuffer(int capacity) {
    if (decodedValues == null || decodedValues.length < capacity) {
      this.decodedValues = new int[capacity];
      this.residualsBuffer = new int[capacity];
      this.excPositionsBuffer = new int[capacity];
    }
    if (packingMode == PFOR_PACKING_MODE_FASTLANES_DELTA && laneBases == null) {
      this.laneBases = new int[FastLanes.LANES];
      this.fastLanesGrid = new int[FastLanes.BLOCK_SIZE];
      this.packedWords = new int[FastLanes.BLOCK_SIZE];
    }
  }

  @Override
  public int readInteger() {
    if (currentIndex >= totalCount) {
      throw new ParquetDecodingException("PFOR int data was already exhausted.");
    }
    ensureVectorDecoded();
    int indexInVector = currentIndex % vectorSize;
    currentIndex++;
    return decodedValues[indexInVector];
  }

  @Override
  void decodeVector(int vectorIdx) {
    int vectorLen = getVectorLength(vectorIdx);
    int pos = getVectorDataPosition(vectorIdx);

    int frameOfReference = vectorsData.getInt(pos);
    int bitWidthByte = vectorsData.get(pos + 4) & 0xFF;
    int bitWidth = bitWidthByte & BIT_WIDTH_MASK;
    boolean delta = (bitWidthByte & DELTA_FLAG) != 0;
    int numExceptions = BytesUtils.readUnsignedShortLittleEndian(vectorsData, pos + 5);
    pos += INT32_VECTOR_INFO_SIZE;
    int startValue = 0;
    if (delta) {
      checkStartValueRoom(vectorIdx, pos);
      startValue = vectorsData.getInt(pos);
      pos += INT32_VALUE_BYTE_WIDTH;
    }
    if (PforFastLanes.fastLanesApplies(packingMode, delta, vectorLen)) {
      checkLaneBasesRoom(vectorIdx, pos);
      laneBases[0] = startValue;
      for (int l = 1; l < FastLanes.LANES; l++) {
        laneBases[l] = vectorsData.getInt(pos);
        pos += INT32_VALUE_BYTE_WIDTH;
      }
      checkVectorInfo(vectorIdx, pos, bitWidth, numExceptions, vectorLen);
      decodeFastLanesDelta(pos, frameOfReference, bitWidth, numExceptions);
      return;
    }
    checkVectorInfo(vectorIdx, pos, bitWidth, numExceptions, vectorLen);

    if (bitWidth > 0) {
      pos = unpackIntsWithBytePacker(vectorsData, pos, residualsBuffer, vectorLen, bitWidth);
    } else {
      for (int i = 0; i < vectorLen; i++) {
        residualsBuffer[i] = 0;
      }
    }

    for (int i = 0; i < vectorLen; i++) {
      decodedValues[i] = residualsBuffer[i] + frameOfReference;
    }

    for (int e = 0; e < numExceptions; e++) {
      int position = BytesUtils.readUnsignedShortLittleEndian(vectorsData, pos);
      checkExceptionPosition(position, vectorLen);
      excPositionsBuffer[e] = position;
      pos += Short.BYTES;
    }
    for (int e = 0; e < numExceptions; e++) {
      decodedValues[excPositionsBuffer[e]] = vectorsData.getInt(pos);
      pos += Integer.BYTES;
    }

    // A delta vector sums its differences after the patch, because summing first would carry an
    // exception's zero placeholder into every later value. The sum wraps, as the writer's
    // subtraction does.
    if (delta) {
      int acc = startValue;
      for (int i = 0; i < vectorLen; i++) {
        acc += decodedValues[i];
        decodedValues[i] = acc;
      }
    }
  }

  /**
   * Decodes an FL_ORDER delta vector: unpack with the frame, patch the exceptions at their FL_ORDER
   * positions, then prefix-sum and untranspose to file order.
   */
  private void decodeFastLanesDelta(int pos, int frameOfReference, int bitWidth, int numExceptions) {
    if (bitWidth > 0) {
      int numWords = bitWidth * FastLanes.LANES;
      // vectorsData is ordered LITTLE_ENDIAN, so getInt reads each word in one load; four byte loads
      // per word here would slow the FL_ORDER decode.
      for (int i = 0; i < numWords; i++) {
        packedWords[i] = vectorsData.getInt(pos + i * Integer.BYTES);
      }
      if (numExceptions == 0) {
        // With no exception to patch between the steps, one pass skips the grid.
        FastLanesKernels.fusedDecode(bitWidth, packedWords, frameOfReference, laneBases, decodedValues);
        return;
      }
      FastLanesKernels.unpackBlock(bitWidth, packedWords, fastLanesGrid, frameOfReference);
      pos += numWords * Integer.BYTES;
    } else {
      Arrays.fill(fastLanesGrid, frameOfReference);
    }
    for (int e = 0; e < numExceptions; e++) {
      int position = BytesUtils.readUnsignedShortLittleEndian(vectorsData, pos);
      checkExceptionPosition(position, FastLanes.BLOCK_SIZE);
      excPositionsBuffer[e] = position;
      pos += Short.BYTES;
    }
    for (int e = 0; e < numExceptions; e++) {
      fastLanesGrid[excPositionsBuffer[e]] = vectorsData.getInt(pos);
      pos += Integer.BYTES;
    }
    FastLanesKernels.prefixSumAndUntranspose(fastLanesGrid, laneBases, decodedValues);
  }

  private int unpackIntsWithBytePacker(ByteBuffer buf, int pos, int[] output, int count, int bitWidth) {
    BytePacker packer = Packer.LITTLE_ENDIAN.newBytePacker(bitWidth);
    int numFullGroups = count / 8;
    int remaining = count % 8;

    for (int g = 0; g < numFullGroups; g++) {
      packer.unpack8Values(buf, pos, output, g * 8);
      pos += bitWidth;
    }

    if (remaining > 0) {
      int totalPackedBytes = (count * bitWidth + 7) / 8;
      int alreadyRead = numFullGroups * bitWidth;
      int partialBytes = totalPackedBytes - alreadyRead;

      for (int i = 0; i < partialBytes; i++) {
        unpackPadBuf[i] = buf.get(pos + i);
      }
      for (int i = partialBytes; i < bitWidth; i++) {
        unpackPadBuf[i] = 0;
      }

      packer.unpack8Values(unpackPadBuf, 0, unpackTempBuf, 0);
      System.arraycopy(unpackTempBuf, 0, output, numFullGroups * 8, remaining);
      pos += partialBytes;
    }

    return pos;
  }
}
