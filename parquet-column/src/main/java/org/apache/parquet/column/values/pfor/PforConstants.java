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

import org.apache.parquet.Preconditions;

/**
 * Constants and layout of PFOR pages. All integers are little-endian.
 *
 * <pre>
 * page:   header (7 bytes) | offset array (4 bytes per vector) | vectors
 * header: packing_mode (1) | log_vector_size (1) | value_byte_width (1) | num_elements (4)
 * vector: frame_of_reference (4 or 8) | bit_width (1) | num_exceptions (2)
 *         | start value (4 or 8; only if bit 7 of bit_width is set)
 *         | lane bases (31 * 4; only in an FL_ORDER vector)
 *         | packed residuals | exception positions (2 each) | exception values (4 or 8 each)
 * </pre>
 *
 * <p>Every multi-byte field is read least significant byte first, byte by byte or through a ByteBuffer
 * ordered LITTLE_ENDIAN, so decoding does not depend on the host's byte order or on alignment. Reads
 * go through bounds-checked ByteBuffer accessors and never extend past the page, so the caller does
 * not pad it.
 *
 * <p>A residual is a value minus the frame of reference. Bits 0..6 of the bit-width byte are the
 * width; bit 7 marks a delta vector, whose values are the differences between successive values
 * and whose first value is the start value. Offsets count from the start of the offset array.
 * Packed residuals take {@code ceil(n * bit_width / 8)} bytes, or {@code 128 * bit_width} bytes in
 * the FastLanes container of an FL_ORDER vector (packing mode 1; see {@link PforFastLanes}).
 */
public final class PforConstants {

  private PforConstants() {
    // Utility class
  }

  public static final int PFOR_PACKING_MODE_FOR_BIT_PACK = 0;
  /** Packing mode 1: delta vectors of one full INT32 block are stored in FL_ORDER. */
  public static final int PFOR_PACKING_MODE_FASTLANES_DELTA = 1;

  public static final int PFOR_HEADER_SIZE = 7;

  public static final int DEFAULT_VECTOR_SIZE = 1024;
  public static final int DEFAULT_VECTOR_SIZE_LOG = 10;

  // num_exceptions is 16 bits, so a vector of 2^15 values is the largest whose exceptions can all
  // be counted.
  static final int MAX_LOG_VECTOR_SIZE = 15;
  static final int MIN_LOG_VECTOR_SIZE = 3;

  // The width has seven bits because 64 needs seven. Reading it with six bits would take an INT64
  // vector of width 64 for a constant vector of width 0, and nothing downstream would notice.
  public static final int BIT_WIDTH_MASK = 0x7F;
  public static final int DELTA_FLAG = 0x80;

  public static final int INT32_VECTOR_INFO_SIZE = 7;
  public static final int INT64_VECTOR_INFO_SIZE = 11;

  public static final int INT32_VALUE_BYTE_WIDTH = 4;
  public static final int INT64_VALUE_BYTE_WIDTH = 8;

  static int validateVectorSize(int vectorSize) {
    Preconditions.checkArgument(
        vectorSize > 0 && (vectorSize & (vectorSize - 1)) == 0,
        "Vector size must be a power of 2, got: %s",
        vectorSize);
    int logSize = Integer.numberOfTrailingZeros(vectorSize);
    Preconditions.checkArgument(
        logSize >= MIN_LOG_VECTOR_SIZE && logSize <= MAX_LOG_VECTOR_SIZE,
        "Vector size log2 must be between %s and %s, got: %s (vectorSize=%s)",
        MIN_LOG_VECTOR_SIZE,
        MAX_LOG_VECTOR_SIZE,
        logSize,
        vectorSize);
    return vectorSize;
  }
}
