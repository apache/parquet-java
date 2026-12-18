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
  protected int packingMode;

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
    if (stream.available() < PFOR_HEADER_SIZE) {
      throw new ParquetDecodingException("PFOR page of " + stream.available() + " bytes is shorter than its "
          + PFOR_HEADER_SIZE + "-byte header");
    }
    ByteBuffer headerBuf = stream.slice(PFOR_HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN);
    int packingMode = headerBuf.get() & 0xFF;
    int logVectorSize = headerBuf.get() & 0xFF;
    int headerValueByteWidth = headerBuf.get() & 0xFF;
    int numElements = headerBuf.getInt();

    if (!isSupportedPackingMode(packingMode)) {
      throw new ParquetDecodingException("Unsupported PFOR packing mode: " + packingMode);
    }
    if (logVectorSize < MIN_LOG_VECTOR_SIZE || logVectorSize > MAX_LOG_VECTOR_SIZE) {
      throw new ParquetDecodingException("Invalid PFOR log vector size: " + logVectorSize + ", must be between "
          + MIN_LOG_VECTOR_SIZE + " and " + MAX_LOG_VECTOR_SIZE);
    }
    if (headerValueByteWidth != columnValueByteWidth) {
      throw new ParquetDecodingException("Invalid PFOR value byte width: " + headerValueByteWidth
          + ", the column type needs " + columnValueByteWidth);
    }
    if (numElements < 0) {
      throw new ParquetDecodingException("Invalid PFOR element count: " + numElements);
    }
    if (numElements > valuesCount) {
      throw new ParquetDecodingException(
          "PFOR header element count " + numElements + " exceeds page valuesCount " + valuesCount);
    }

    // Packing mode 1 is defined for INT32 pages whose vectors are one block each.
    if (packingMode == PFOR_PACKING_MODE_FASTLANES_DELTA
        && (headerValueByteWidth != INT32_VALUE_BYTE_WIDTH
            || !PforFastLanes.pageCanUseFastLanes(1 << logVectorSize))) {
      throw new ParquetDecodingException(
          "PFOR FastLanes delta mode needs 1024-value int vectors, got value width " + headerValueByteWidth
              + " and log vector size " + logVectorSize);
    }

    // The page is checked in locals and the fields are set only once it passes, so a rejected page
    // leaves the reader unchanged.
    int pageVectorSize = 1 << logVectorSize;
    // In long: a count near Integer.MAX_VALUE would overflow the rounding up.
    int pageNumVectors = (int) (((long) numElements + pageVectorSize - 1) / pageVectorSize);

    long payloadSize = stream.available();
    if ((long) pageNumVectors * Integer.BYTES > payloadSize) {
      throw new ParquetDecodingException("PFOR offset array for " + pageNumVectors
          + " vectors does not fit in a page body of " + payloadSize + " bytes");
    }
    int pageOffsetArraySize = pageNumVectors * Integer.BYTES;
    ByteBuffer offsetBuf = stream.slice(pageOffsetArraySize).order(ByteOrder.LITTLE_ENDIAN);
    int[] offsets = new int[pageNumVectors];
    for (int v = 0; v < pageNumVectors; v++) {
      offsets[v] = offsetBuf.getInt();
    }
    validateOffsets(offsets, pageOffsetArraySize, payloadSize);

    int remainingBytes = (int) stream.available();
    ByteBuffer rawSlice = stream.slice(remainingBytes);

    this.packingMode = packingMode;
    this.vectorSize = pageVectorSize;
    this.totalCount = numElements;
    this.valueByteWidth = headerValueByteWidth;
    this.vectorInfoSize =
        headerValueByteWidth == INT32_VALUE_BYTE_WIDTH ? INT32_VECTOR_INFO_SIZE : INT64_VECTOR_INFO_SIZE;
    this.numVectors = pageNumVectors;
    this.currentIndex = 0;
    this.currentVectorIndex = -1;
    this.offsetArraySize = pageOffsetArraySize;
    this.vectorOffsets = offsets;
    this.vectorsData = rawSlice.slice().order(ByteOrder.LITTLE_ENDIAN);

    allocateDecodedBuffer(vectorSize);
  }

  /** Packing modes 0 and 1 are defined, and a page that names any other is rejected. */
  private static boolean isSupportedPackingMode(int packingMode) {
    return packingMode == PFOR_PACKING_MODE_FOR_BIT_PACK || packingMode == PFOR_PACKING_MODE_FASTLANES_DELTA;
  }

  /**
   * Checks the offset array when the page is opened: the first vector follows the array, each later
   * vector starts after the one before it, and every vector starts inside the page body.
   */
  private static void validateOffsets(int[] vectorOffsets, int offsetArraySize, long payloadSize) {
    long previous = -1;
    for (int v = 0; v < vectorOffsets.length; v++) {
      long offset = vectorOffsets[v] & 0xFFFFFFFFL;
      if (v == 0) {
        if (offset != offsetArraySize) {
          throw new ParquetDecodingException("PFOR first vector offset " + offset + " does not follow the "
              + offsetArraySize + " byte offset array");
        }
      } else if (offset <= previous) {
        throw new ParquetDecodingException("PFOR vector " + v + " offset " + offset + " does not follow offset "
            + previous + " of the vector before it");
      }
      if (offset >= payloadSize) {
        throw new ParquetDecodingException("PFOR vector " + v + " offset " + offset + " is past the end of the "
            + payloadSize + " byte page body");
      }
      previous = offset;
    }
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
   * Checks a vector's bit width, exception count and size against the bytes that remain. They come
   * off the wire and size the writes into the fixed-size decode buffers.
   *
   * @param pos position of the packed values: after the vector info, and after the start value in
   *     a delta vector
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

  /**
   * Checks that a delta vector's start value is inside the page. The offset check ran before the
   * delta flag was known, so it did not cover these bytes.
   *
   * @param pos position of the start value, after the vector info
   */
  protected void checkStartValueRoom(int pos) {
    if (pos + valueByteWidth > vectorsData.limit()) {
      throw new ParquetDecodingException("PFOR delta vector needs " + valueByteWidth
          + " bytes for its start value but only " + (vectorsData.limit() - pos) + " remain");
    }
  }

  /** Checks that the 31 lane bases of a vector stored in FL_ORDER are inside the page. */
  protected void checkLaneBasesRoom(int pos) {
    int needed = PforFastLanes.STORED_LANE_BASES * valueByteWidth;
    if (pos + needed > vectorsData.limit()) {
      throw new ParquetDecodingException("PFOR FL_ORDER vector needs " + needed
          + " bytes for its lane bases but only " + (vectorsData.limit() - pos) + " remain");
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
