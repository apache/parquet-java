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
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.values.bitpacking.BytePackerForLong;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.io.ParquetDecodingException;

/** Reads INT64 PFOR pages; see {@code PforValuesReader} and {@code PforConstants}. */
public final class PforValuesReaderForLong extends PforValuesReader {

  private long[] decodedValues;

  private long[] residualsBuffer;
  private int[] excPositionsBuffer;
  private final byte[] unpackPadBuf = new byte[Long.SIZE]; // one group of 8 values at 64 bits
  private final long[] unpackTempBuf = new long[8];

  public PforValuesReaderForLong() {
    super(INT64_VALUE_BYTE_WIDTH);
  }

  @Override
  void allocateDecodedBuffer(int capacity) {
    if (decodedValues == null || decodedValues.length < capacity) {
      this.decodedValues = new long[capacity];
      this.residualsBuffer = new long[capacity];
      this.excPositionsBuffer = new int[capacity];
    }
  }

  @Override
  public long readLong() {
    if (currentIndex >= totalCount) {
      throw new ParquetDecodingException("PFOR long data was already exhausted.");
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

    long frameOfReference = vectorsData.getLong(pos);
    int bitWidthByte = vectorsData.get(pos + 8) & 0xFF;
    int bitWidth = bitWidthByte & BIT_WIDTH_MASK;
    boolean delta = (bitWidthByte & DELTA_FLAG) != 0;
    int numExceptions = BytesUtils.readUnsignedShortLittleEndian(vectorsData, pos + 9);
    pos += INT64_VECTOR_INFO_SIZE;
    long startValue = 0;
    if (delta) {
      checkStartValueRoom(vectorIdx, pos);
      startValue = vectorsData.getLong(pos);
      pos += INT64_VALUE_BYTE_WIDTH;
    }
    checkVectorInfo(vectorIdx, pos, bitWidth, numExceptions, vectorLen);

    if (bitWidth > 0) {
      pos = unpackLongsWithBytePacker(vectorsData, pos, residualsBuffer, vectorLen, bitWidth);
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
      decodedValues[excPositionsBuffer[e]] = vectorsData.getLong(pos);
      pos += Long.BYTES;
    }

    // A delta vector sums its differences after the patch, because summing first would carry an
    // exception's zero placeholder into every later value. The sum wraps, as the writer's
    // subtraction does.
    if (delta) {
      long acc = startValue;
      for (int i = 0; i < vectorLen; i++) {
        acc += decodedValues[i];
        decodedValues[i] = acc;
      }
    }
  }

  private int unpackLongsWithBytePacker(ByteBuffer buf, int pos, long[] output, int count, int bitWidth) {
    BytePackerForLong packer = Packer.LITTLE_ENDIAN.newBytePackerForLong(bitWidth);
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
