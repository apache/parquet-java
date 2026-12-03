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
 * <p>PFOR encoding compresses integer columns (INT32/INT64) by:
 * <ol>
 *   <li>Subtracting each vector's minimum value, its frame of reference</li>
 *   <li>Choosing a bit width with a cost model</li>
 *   <li>Bit-packing the residuals at that width</li>
 *   <li>Storing the values that do not fit, the exceptions, with their positions</li>
 * </ol>
 */
public final class PforConstants {

  private PforConstants() {
    // Utility class
  }

  public static final int PFOR_PACKING_MODE_FOR_BIT_PACK = 0;
  public static final int PFOR_HEADER_SIZE = 7;

  public static final int DEFAULT_VECTOR_SIZE = 1024;
  public static final int DEFAULT_VECTOR_SIZE_LOG = 10;

  // num_exceptions is 16 bits, so a vector of 2^15 values is the largest whose exceptions can all
  // be counted.
  static final int MAX_LOG_VECTOR_SIZE = 15;
  static final int MIN_LOG_VECTOR_SIZE = 3;

  // Maximum exceptions per vector (uint16)
  public static final int MAX_EXCEPTIONS = 65535;

  // Bit 7 of a vector's bit width byte is reserved. A reader rejects a vector that sets it,
  // because a later version of the format may give it a meaning.
  static final int RESERVED_BIT_WIDTH_BIT = 0x80;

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
