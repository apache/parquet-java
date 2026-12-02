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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.io.ParquetDecodingException;

/**
 * Reads a PFOR page, whose layout is described in {@link PforConstants}. A vector is decoded on first
 * access, so skipping values does not decode the vectors it passes.
 */
abstract class PforValuesReader extends ValuesReader {

  protected int vectorSize;
  protected int totalCount;
  protected int numVectors;
  protected int currentIndex;
  protected int currentVectorIndex;
  protected int valueByteWidth;
  protected int vectorInfoSize;

  protected int[] vectorOffsets;
  protected ByteBuffer vectorsData;
  protected int offsetArraySize;

  // The value width of the reader's column type. A page must declare the same width.
  private final int columnValueByteWidth;

  PforValuesReader(int columnValueByteWidth) {
    this.columnValueByteWidth = columnValueByteWidth;
    this.currentVectorIndex = -1;
  }

  @Override
  public void initFromPage(int valuesCount, ByteBufferInputStream stream)
      throws ParquetDecodingException, IOException {
    ByteBuffer headerBuf = stream.slice(PFOR_HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN);
    int packingMode = headerBuf.get() & 0xFF;
    int logVectorSize = headerBuf.get() & 0xFF;
    int valueBW = headerBuf.get() & 0xFF;
    int numElements = headerBuf.getInt();

    if (packingMode != PFOR_PACKING_MODE_FOR) {
      throw new ParquetDecodingException("Unsupported PFOR packing mode: " + packingMode);
    }
    if (logVectorSize < MIN_LOG_VECTOR_SIZE || logVectorSize > MAX_LOG_VECTOR_SIZE) {
      throw new ParquetDecodingException("Invalid PFOR log vector size: " + logVectorSize + ", must be between "
          + MIN_LOG_VECTOR_SIZE + " and " + MAX_LOG_VECTOR_SIZE);
    }
    if (valueBW != columnValueByteWidth) {
      throw new ParquetDecodingException(
          "Invalid PFOR value byte width: " + valueBW + ", the column type needs " + columnValueByteWidth);
    }
    if (numElements < 0) {
      throw new ParquetDecodingException("Invalid PFOR element count: " + numElements);
    }
    if (numElements > valuesCount) {
      throw new ParquetDecodingException(
          "PFOR header element count " + numElements + " exceeds page valuesCount " + valuesCount);
    }

    this.vectorSize = 1 << logVectorSize;
    this.totalCount = numElements;
    this.valueByteWidth = valueBW;
    this.vectorInfoSize = valueBW == INT32_VALUE_BYTE_WIDTH ? INT32_VECTOR_INFO_SIZE : INT64_VECTOR_INFO_SIZE;
    // In long: a count near Integer.MAX_VALUE would overflow the rounding up.
    this.numVectors = (int) (((long) numElements + vectorSize - 1) / vectorSize);
    this.currentIndex = 0;
    this.currentVectorIndex = -1;

    this.offsetArraySize = numVectors * Integer.BYTES;
    ByteBuffer offsetBuf = stream.slice(offsetArraySize).order(ByteOrder.LITTLE_ENDIAN);
    this.vectorOffsets = new int[numVectors];
    for (int v = 0; v < numVectors; v++) {
      vectorOffsets[v] = offsetBuf.getInt();
    }

    int remainingBytes = (int) stream.available();
    ByteBuffer rawSlice = stream.slice(remainingBytes);
    this.vectorsData = rawSlice.slice().order(ByteOrder.LITTLE_ENDIAN);

    allocateDecodedBuffer(vectorSize);
  }

  protected int getVectorLength(int vectorIdx) {
    if (vectorIdx < numVectors - 1) {
      return vectorSize;
    }
    int lastVectorLen = totalCount % vectorSize;
    return lastVectorLen == 0 ? vectorSize : lastVectorLen;
  }

  // vectorsData starts after the offset array, so the offset is rebased. It comes off the wire, so
  // it must leave room for the vector info.
  protected int getVectorDataPosition(int vectorIdx) {
    int pos = vectorOffsets[vectorIdx] - offsetArraySize;
    if (pos < 0 || pos + vectorInfoSize > vectorsData.limit()) {
      throw new ParquetDecodingException("PFOR vector " + vectorIdx + " offset "
          + vectorOffsets[vectorIdx] + " is outside a page body of " + vectorsData.limit()
          + " bytes");
    }
    return pos;
  }

  /**
   * Reads a vector's bit width, rejecting a width byte that sets the reserved bit.
   *
   * @param pos position of the width byte
   */
  protected int readBitWidth(int pos, int vectorIdx) {
    int widthByte = vectorsData.get(pos) & 0xFF;
    if ((widthByte & RESERVED_BIT_WIDTH_BIT) != 0) {
      throw new ParquetDecodingException(
          "PFOR vector " + vectorIdx + " sets the reserved bit of its bit width byte: " + widthByte);
    }
    return widthByte;
  }

  /**
   * Checks a vector's bit width, exception count and size against the bytes that remain. They come
   * off the wire and size the writes into the fixed-size decode buffers.
   *
   * @param pos position of the packed values, that is, just past the vector info
   */
  protected void checkVectorInfo(int pos, int bitWidth, int numExceptions, int vectorLen) {
    int maxBitWidth = valueByteWidth * Byte.SIZE;
    if (bitWidth > maxBitWidth) {
      throw new ParquetDecodingException("PFOR bit width " + bitWidth + " exceeds " + maxBitWidth);
    }
    if (numExceptions > vectorLen) {
      throw new ParquetDecodingException(
          "PFOR vector has " + numExceptions + " exceptions but only " + vectorLen + " elements");
    }
    long needed = ((long) vectorLen * bitWidth + 7) / 8 + (long) numExceptions * (Short.BYTES + valueByteWidth);
    long remaining = vectorsData.limit() - (long) pos;
    if (needed > remaining) {
      throw new ParquetDecodingException(
          "PFOR vector needs " + needed + " bytes but only " + remaining + " remain");
    }
  }

  /** Exception positions index the decode buffer, so one past the end is a bad write. */
  protected static void checkExceptionPosition(int position, int vectorLen) {
    if (position >= vectorLen) {
      throw new ParquetDecodingException(
          "PFOR exception position " + position + " is outside a vector of " + vectorLen + " elements");
    }
  }

  @Override
  public void skip() {
    skip(1);
  }

  @Override
  public void skip(int n) {
    // Compared as the room left, since currentIndex + n can overflow.
    if (n < 0 || n > totalCount - currentIndex) {
      throw new ParquetDecodingException(String.format(
          "Cannot skip this many elements. Current index: %d. Skip %d. Total count: %d",
          currentIndex, n, totalCount));
    }
    currentIndex += n;
  }

  protected void ensureVectorDecoded() {
    int vectorIdx = currentIndex / vectorSize;
    if (vectorIdx != currentVectorIndex) {
      decodeVector(vectorIdx);
      currentVectorIndex = vectorIdx;
    }
  }

  protected abstract void allocateDecodedBuffer(int capacity);

  protected abstract void decodeVector(int vectorIdx);

  protected static int getShortLE(ByteBuffer buf, int pos) {
    return (buf.get(pos) & 0xFF) | ((buf.get(pos + 1) & 0xFF) << 8);
  }

  protected static int getIntLE(ByteBuffer buf, int pos) {
    return (buf.get(pos) & 0xFF)
        | ((buf.get(pos + 1) & 0xFF) << 8)
        | ((buf.get(pos + 2) & 0xFF) << 16)
        | ((buf.get(pos + 3) & 0xFF) << 24);
  }

  protected static long getLongLE(ByteBuffer buf, int pos) {
    return (buf.get(pos) & 0xFFL)
        | ((buf.get(pos + 1) & 0xFFL) << 8)
        | ((buf.get(pos + 2) & 0xFFL) << 16)
        | ((buf.get(pos + 3) & 0xFFL) << 24)
        | ((buf.get(pos + 4) & 0xFFL) << 32)
        | ((buf.get(pos + 5) & 0xFFL) << 40)
        | ((buf.get(pos + 6) & 0xFFL) << 48)
        | ((buf.get(pos + 7) & 0xFFL) << 56);
  }
}
