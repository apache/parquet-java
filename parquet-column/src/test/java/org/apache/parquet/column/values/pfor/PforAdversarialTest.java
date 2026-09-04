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

import static org.apache.parquet.column.values.pfor.PforTestPages.intPage;
import static org.apache.parquet.column.values.pfor.PforTestPages.intReader;
import static org.apache.parquet.column.values.pfor.PforTestPages.longPage;
import static org.apache.parquet.column.values.pfor.PforTestPages.longReader;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.io.ParquetDecodingException;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Feeds the PFOR readers malformed pages and checks that each one fails with a
 * ParquetDecodingException naming the problem, rather than crashing or returning garbage.
 */
public class PforAdversarialTest {

  private static final int VECTOR_SIZE = PforConstants.DEFAULT_VECTOR_SIZE;

  // Header field offsets.
  private static final int PACKING_MODE_AT = 0;
  private static final int LOG_VECTOR_SIZE_AT = 1;
  private static final int VALUE_BYTE_WIDTH_AT = 2;
  private static final int NUM_ELEMENTS_AT = 3;
  private static final int OFFSETS_AT = PforConstants.PFOR_HEADER_SIZE;

  // The five-element pages below hold one vector, so the page is a 7-byte header,
  // a single 4-byte offset, and then that vector's info.
  private static final int VECTOR_START = PforConstants.PFOR_HEADER_SIZE + Integer.BYTES;
  private static final int OUTLIER_VECTOR_LEN = 5;

  private static byte[] validIntPage(int valueCount, int vectorSize) throws Exception {
    int[] values = new int[valueCount];
    for (int i = 0; i < valueCount; i++) {
      values[i] = i * 7 + 3;
    }
    return intPage(vectorSize, values);
  }

  private static byte[] validLongPage(int valueCount, int vectorSize) throws Exception {
    long[] values = new long[valueCount];
    for (int i = 0; i < valueCount; i++) {
      values[i] = (long) i * 13 + 5;
    }
    return longPage(vectorSize, values);
  }

  // One value far above the cluster, which the cost model stores as an exception.
  private static final int[] OUTLIER_INTS = {100, 101, 102, 103, 50000};

  // An INT64 exception costs 80 bits, so the outlier has to sit further out still:
  // 50,000 would be cheaper to pack at 16 bits than to store as an exception.
  private static final long[] OUTLIER_LONGS = {100L, 101L, 102L, 103L, 100L + (1L << 40)};

  private static byte[] outlierIntPage() throws Exception {
    return intPage(8, OUTLIER_INTS);
  }

  private static byte[] outlierLongPage() throws Exception {
    return longPage(8, OUTLIER_LONGS);
  }

  private static int bitWidthOffset(int vectorInfoSize) {
    return VECTOR_START + vectorInfoSize - 3;
  }

  private static int numExceptionsOffset(int vectorInfoSize) {
    return VECTOR_START + vectorInfoSize - 2;
  }

  // Offset of the first stored exception position: past the vector info and the
  // packed residuals, whose length depends on the width the writer chose.
  private static int exceptionPositionOffset(byte[] page, int vectorInfoSize) {
    int bitWidth = page[bitWidthOffset(vectorInfoSize)] & 0xFF;
    int packedBytes = (OUTLIER_VECTOR_LEN * bitWidth + 7) / 8;
    return VECTOR_START + vectorInfoSize + packedBytes;
  }

  private static int shortLE(byte[] page, int pos) {
    return (page[pos] & 0xFF) | ((page[pos + 1] & 0xFF) << 8);
  }

  private static byte[] putShortLE(byte[] original, int pos, int value) {
    byte[] copy = original.clone();
    copy[pos] = (byte) (value & 0xFF);
    copy[pos + 1] = (byte) ((value >>> 8) & 0xFF);
    return copy;
  }

  private static byte[] mutate(byte[] original, int offset, byte value) {
    byte[] copy = original.clone();
    copy[offset] = value;
    return copy;
  }

  private static byte[] truncate(byte[] original, int newLen) {
    byte[] copy = new byte[newLen];
    System.arraycopy(original, 0, copy, 0, newLen);
    return copy;
  }

  private static byte[] putIntLE(byte[] original, int pos, int value) {
    byte[] copy = original.clone();
    copy[pos] = (byte) value;
    copy[pos + 1] = (byte) (value >>> 8);
    copy[pos + 2] = (byte) (value >>> 16);
    copy[pos + 3] = (byte) (value >>> 24);
    return copy;
  }

  private static void initIntReader(byte[] page, int valuesCount) throws Exception {
    intReader(page, valuesCount).readInteger();
  }

  private static void initLongReader(byte[] page, int valuesCount) throws Exception {
    longReader(page, valuesCount).readLong();
  }

  private static void assertRejected(ThrowingCallable read, String message) {
    assertThatThrownBy(read).isInstanceOf(ParquetDecodingException.class).hasMessageContaining(message);
  }

  @Test
  public void sanityBaselineDecodesClean() throws Exception {
    PforValuesReaderForInt reader = intReader(validIntPage(2048, VECTOR_SIZE), 2048);
    for (int i = 0; i < 2048; i++) {
      assertThat(reader.readInteger()).isEqualTo(i * 7 + 3);
    }
  }

  @Test
  public void sanityBaselineLongDecodesClean() throws Exception {
    PforValuesReaderForLong reader = longReader(validLongPage(2048, VECTOR_SIZE), 2048);
    for (int i = 0; i < 2048; i++) {
      assertThat(reader.readLong()).isEqualTo((long) i * 13 + 5);
    }
  }

  // Header validation

  @Test
  public void rejectsBadPackingMode() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, PACKING_MODE_AT, (byte) 99);
    assertRejected(() -> initIntReader(bad, 1024), "Unsupported PFOR packing mode");
  }

  // MIN_LOG_VECTOR_SIZE is 3 and MAX_LOG_VECTOR_SIZE is 15.
  @ParameterizedTest
  @ValueSource(ints = {2, 16})
  public void rejectsLogVectorSizeOutOfRange(int logVectorSize) throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, LOG_VECTOR_SIZE_AT, (byte) logVectorSize);
    assertRejected(() -> initIntReader(bad, 1024), "Invalid PFOR log vector size");
  }

  @Test
  public void rejectsBadValueByteWidth() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, VALUE_BYTE_WIDTH_AT, (byte) 3); // must be 4 or 8
    assertRejected(() -> initIntReader(bad, 1024), "Invalid PFOR value byte width");
  }

  // The width bounds the bit width and sizes each vector info, so a page of the other integer type
  // must not reach the vector decode.
  @Test
  public void rejectsLongPageInIntReader() throws Exception {
    byte[] page = validLongPage(1024, VECTOR_SIZE);
    assertRejected(() -> initIntReader(page, 1024), "Invalid PFOR value byte width");
  }

  @Test
  public void rejectsIntPageInLongReader() throws Exception {
    byte[] page = validIntPage(1, VECTOR_SIZE);
    assertRejected(() -> initLongReader(page, 1), "Invalid PFOR value byte width");
  }

  @Test
  public void rejectsNegativeNumElements() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = putIntLE(page, NUM_ELEMENTS_AT, -1);
    assertRejected(() -> initIntReader(bad, 1024), "Invalid PFOR element count");
  }

  @Test
  public void rejectsNumElementsGreaterThanValuesCount() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    // The page header says 1024 elements; the reader is given valuesCount 500.
    assertRejected(() -> initIntReader(page, 500), "exceeds page valuesCount");
  }

  // Offset array validation. A two-vector page has its offsets at bytes 7..14: the first must equal
  // the 8-byte array, the second must follow the first, and both must point inside the page body.

  @Test
  public void rejectsFirstOffsetNotFollowingOffsetArray() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, OFFSETS_AT, 12);
    assertRejected(() -> initIntReader(bad, 2048), "does not follow the");
  }

  @Test
  public void rejectsOffsetsOutOfOrder() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, OFFSETS_AT + Integer.BYTES, 8);
    assertRejected(() -> initIntReader(bad, 2048), "of the vector before it");
  }

  @Test
  public void rejectsOffsetPastEndOfPage() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, OFFSETS_AT + Integer.BYTES, page.length);
    assertRejected(() -> initIntReader(bad, 2048), "is past the end of the");
  }

  @Test
  public void rejectsOffsetArrayLargerThanPage() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    // Claim a million elements in a page that holds one vector, with a value count to match.
    byte[] bad = putIntLE(page, NUM_ELEMENTS_AT, 1_000_000);
    assertRejected(() -> initIntReader(bad, 1_000_000), "does not fit in a page body");
  }

  @Test
  public void rejectsAPageShorterThanItsHeader() throws Exception {
    byte[] page = validIntPage(8, 8);
    assertRejected(() -> initIntReader(truncate(page, PforConstants.PFOR_HEADER_SIZE - 1), 8), "shorter than");
  }

  // Writers store positions in increasing order. This reader also accepts a decreasing or repeated
  // pair and patches in stored order, so a repeated position takes the last value.
  @Test
  public void exceptionPositionsApplyInStoredOrder() throws Exception {
    int[] values = {100, 101, 102, 50000, 104, 105, 106, 107, 108, 60000, 110, 111};
    byte[] page = intPage(16, values);
    assertThat(shortLE(page, numExceptionsOffset(PforConstants.INT32_VECTOR_INFO_SIZE)))
        .as("exceptions")
        .isEqualTo(2);
    int width = page[bitWidthOffset(PforConstants.INT32_VECTOR_INFO_SIZE)] & 0xFF;
    int at = VECTOR_START + PforConstants.INT32_VECTOR_INFO_SIZE + (values.length * width + 7) / 8;

    byte[] decreasing = putShortLE(putShortLE(page, at, 9), at + 2, 3);
    decreasing = putIntLE(putIntLE(decreasing, at + 4, 60000), at + 8, 50000);
    PforValuesReaderForInt reader = intReader(decreasing, values.length);
    for (int value : values) {
      assertThat(reader.readInteger()).isEqualTo(value);
    }

    // Both exceptions patch slot 3, so it holds the second value.
    byte[] repeated = putShortLE(page, at + 2, 3);
    reader = intReader(repeated, values.length);
    reader.skip(3);
    assertThat(reader.readInteger()).isEqualTo(60000);
  }

  // Rounding the count up to whole vectors overflows an int near Integer.MAX_VALUE.
  @Test
  public void rejectsElementCountThatOverflowsTheVectorCount() throws Exception {
    byte[] page = validIntPage(8, 8);
    byte[] bad = putIntLE(page, 3, Integer.MAX_VALUE);
    assertRejected(() -> initIntReader(bad, Integer.MAX_VALUE), "does not fit in a page body");
  }

  @Test
  public void aRejectedPageLeavesAFreshReaderWithNothingToRead() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, PforConstants.PFOR_HEADER_SIZE + Integer.BYTES, page.length);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    assertThatThrownBy(() -> reader.initFromPage(2048, ByteBufferInputStream.wrap(ByteBuffer.wrap(bad))))
        .isInstanceOf(ParquetDecodingException.class);
    assertThatThrownBy(reader::readInteger).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void aRejectedPageLeavesTheEarlierPageReadable() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, PforConstants.PFOR_HEADER_SIZE + Integer.BYTES, page.length);
    PforValuesReaderForInt reader = intReader(page, 2048);
    assertThat(reader.readInteger()).isEqualTo(3);
    assertThatThrownBy(() -> reader.initFromPage(2048, ByteBufferInputStream.wrap(ByteBuffer.wrap(bad))))
        .isInstanceOf(ParquetDecodingException.class);
    // The second value of the first page, 1 * 7 + 3.
    assertThat(reader.readInteger()).isEqualTo(10);
  }

  // Truncation / corruption

  @Test
  public void rejectsHeaderOnlyPage() throws Exception {
    byte[] page = truncate(validIntPage(100, VECTOR_SIZE), PforConstants.PFOR_HEADER_SIZE);
    assertRejected(() -> initIntReader(page, 100), "does not fit in a page body");
  }

  @Test
  public void rejectsPageTruncatedMidOffsetArray() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = truncate(page, OFFSETS_AT + 2);
    assertRejected(() -> initIntReader(bad, 2048), "does not fit in a page body");
  }

  @Test
  public void rejectsPageTruncatedMidVectorData() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    // Keep the header and offset array, and cut into the vector data.
    int offsetArrayEnd = OFFSETS_AT + 2 * Integer.BYTES;
    byte[] bad = truncate(page, offsetArrayEnd + 3);
    assertRejected(() -> initIntReader(bad, 2048), "is past the end of the");
  }

  @Test
  public void outlierPagesCarryAnException() throws Exception {
    assertThat(shortLE(outlierIntPage(), numExceptionsOffset(PforConstants.INT32_VECTOR_INFO_SIZE)))
        .as("int outlier exceptions")
        .isPositive();
    assertThat(shortLE(outlierLongPage(), numExceptionsOffset(PforConstants.INT64_VECTOR_INFO_SIZE)))
        .as("long outlier exceptions")
        .isPositive();
  }

  @Test
  public void rejectsExceptionCountAboveVectorLength() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = putShortLE(page, numExceptionsOffset(PforConstants.INT32_VECTOR_INFO_SIZE), 6);
    assertRejected(() -> initIntReader(bad, OUTLIER_VECTOR_LEN), "exceptions but only");
  }

  @Test
  public void rejectsExceptionPositionPastEndOfVector() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = putShortLE(page, exceptionPositionOffset(page, PforConstants.INT32_VECTOR_INFO_SIZE), 100);
    assertRejected(() -> initIntReader(bad, OUTLIER_VECTOR_LEN), "is outside a vector of");
  }

  @Test
  public void rejectsExceptionPositionPastEndOfVectorLong() throws Exception {
    byte[] page = outlierLongPage();
    byte[] bad = putShortLE(page, exceptionPositionOffset(page, PforConstants.INT64_VECTOR_INFO_SIZE), 100);
    assertRejected(() -> initLongReader(bad, OUTLIER_VECTOR_LEN), "is outside a vector of");
  }

  @Test
  public void rejectsBitWidthAboveValueWidth() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = mutate(page, bitWidthOffset(PforConstants.INT32_VECTOR_INFO_SIZE), (byte) 33);
    assertRejected(() -> initIntReader(bad, OUTLIER_VECTOR_LEN), "exceeds 32");
  }

  @Test
  public void rejectsExceptionValuesTruncated() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = truncate(page, page.length - Integer.BYTES);
    assertRejected(() -> initIntReader(bad, OUTLIER_VECTOR_LEN), "bytes but only");
  }

  // The writer takes delta mode for these vectors: a step of 1000 over 64 values needs 16 bits per
  // value, while the differences are constant and pack at width 0.
  private static final int DELTA_VECTOR_LEN = 64;

  private static byte[] deltaIntPage() throws Exception {
    int[] values = new int[DELTA_VECTOR_LEN];
    for (int i = 0; i < DELTA_VECTOR_LEN; i++) {
      values[i] = 1_000_000 + i * 1000;
    }
    return requireDeltaVector(intPage(DELTA_VECTOR_LEN, values), PforConstants.INT32_VECTOR_INFO_SIZE);
  }

  private static byte[] deltaLongPage() throws Exception {
    long[] values = new long[DELTA_VECTOR_LEN];
    for (int i = 0; i < DELTA_VECTOR_LEN; i++) {
      values[i] = 1_700_000_000_000L + (long) i * 100_000;
    }
    return requireDeltaVector(longPage(DELTA_VECTOR_LEN, values), PforConstants.INT64_VECTOR_INFO_SIZE);
  }

  // A delta vector with one difference far outside the cluster, so it carries an
  // exception whose position the tests below can corrupt.
  private static byte[] deltaOutlierIntPage() throws Exception {
    int[] values = new int[DELTA_VECTOR_LEN];
    for (int i = 0; i < DELTA_VECTOR_LEN; i++) {
      values[i] = 500 + i * 3 + (i >= 40 ? 5_000_000 : 0);
    }
    return requireDeltaVector(intPage(DELTA_VECTOR_LEN, values), PforConstants.INT32_VECTOR_INFO_SIZE);
  }

  // The tests that corrupt a delta vector only mean something if the writer chose the
  // mode in the first place.
  private static byte[] requireDeltaVector(byte[] page, int vectorInfoSize) {
    assertThat(page[bitWidthOffset(vectorInfoSize)] & PforConstants.DELTA_FLAG)
        .as("delta flag")
        .isNotZero();
    return page;
  }

  // Past the vector info, the start value, and the packed residuals.
  private static int deltaExceptionPositionOffset(byte[] page, int vectorInfoSize) {
    int bitWidth = page[bitWidthOffset(vectorInfoSize)] & PforConstants.BIT_WIDTH_MASK;
    int packedBytes = (DELTA_VECTOR_LEN * bitWidth + 7) / 8;
    return VECTOR_START + vectorInfoSize + Integer.BYTES + packedBytes;
  }

  // With bit 7 set the four bytes after the vector info are a start value. They fit in this page, but
  // the packed differences and exceptions that follow them do not, so the reader rejects the page.
  @Test
  public void rejectsDeltaFlagOnAVectorTooShortForADeltaLayout() throws Exception {
    byte[] page = outlierIntPage();
    int at = bitWidthOffset(PforConstants.INT32_VECTOR_INFO_SIZE);
    byte[] withDeltaFlag = mutate(page, at, (byte) (page[at] | PforConstants.DELTA_FLAG));
    assertRejected(() -> initIntReader(withDeltaFlag, OUTLIER_VECTOR_LEN), "bytes but only");
  }

  // A delta vector's start value is bounded separately from its residuals, because the
  // header bound was checked before the flag was known.
  @Test
  public void rejectsDeltaVectorWithTruncatedStartValue() throws Exception {
    byte[] page = deltaIntPage();
    // Keep the vector info and two of the start value's four bytes.
    byte[] bad = truncate(page, VECTOR_START + PforConstants.INT32_VECTOR_INFO_SIZE + 2);
    assertRejected(() -> initIntReader(bad, DELTA_VECTOR_LEN), "start value");
  }

  @Test
  public void rejectsDeltaVectorWithTruncatedStartValueLong() throws Exception {
    byte[] page = deltaLongPage();
    byte[] bad = truncate(page, VECTOR_START + PforConstants.INT64_VECTOR_INFO_SIZE + 3);
    assertRejected(() -> initLongReader(bad, DELTA_VECTOR_LEN), "start value");
  }

  // A corrupt page can claim a width the value type cannot hold, and a set delta flag must not
  // bypass the width check.
  @Test
  public void rejectsBitWidthAboveValueWidthInADeltaVector() throws Exception {
    byte[] page = deltaIntPage();
    int at = bitWidthOffset(PforConstants.INT32_VECTOR_INFO_SIZE);
    byte[] bad = mutate(page, at, (byte) (PforConstants.DELTA_FLAG | 33));
    assertRejected(() -> initIntReader(bad, DELTA_VECTOR_LEN), "exceeds 32");
  }

  @Test
  public void rejectsExceptionPositionPastEndOfDeltaVector() throws Exception {
    byte[] page = deltaOutlierIntPage();
    assertThat(shortLE(page, numExceptionsOffset(PforConstants.INT32_VECTOR_INFO_SIZE)))
        .as("exceptions")
        .isPositive();
    int at = deltaExceptionPositionOffset(page, PforConstants.INT32_VECTOR_INFO_SIZE);
    byte[] bad = putShortLE(page, at, 100);
    assertRejected(() -> initIntReader(bad, DELTA_VECTOR_LEN), "is outside a vector of");
  }

  // Skip/read bounds

  @ParameterizedTest
  @ValueSource(ints = {101, -1})
  public void rejectsSkipOutOfRange(int skip) throws Exception {
    byte[] page = validIntPage(100, 8);
    PforValuesReaderForInt reader = intReader(page, 100);
    assertRejected(() -> reader.skip(skip), "Cannot skip");
  }

  @Test
  public void rejectsSkipThatOverflowsTheIndex() throws Exception {
    byte[] page = validIntPage(16, 8);
    PforValuesReaderForInt reader = intReader(page, 16);
    reader.readInteger();
    assertThatThrownBy(() -> reader.skip(Integer.MAX_VALUE)).isInstanceOf(ParquetDecodingException.class);
    // The rejected skip leaves the index on the second value, 1 * 7 + 3.
    assertThat(reader.readInteger()).isEqualTo(10);
  }

  @Test
  public void rejectsReadPastEnd() throws Exception {
    byte[] page = validIntPage(10, 8);
    PforValuesReaderForInt reader = intReader(page, 10);
    for (int i = 0; i < 10; i++) {
      reader.readInteger();
    }
    assertRejected(reader::readInteger, "already exhausted");
  }

  @Test
  public void rejectsLongReadPastEnd() throws Exception {
    byte[] page = validLongPage(10, 8);
    PforValuesReaderForLong reader = longReader(page, 10);
    for (int i = 0; i < 10; i++) {
      reader.readLong();
    }
    assertRejected(reader::readLong, "already exhausted");
  }

  @Test
  public void skipAcrossVectorBoundary() throws Exception {
    int vectorSize = 8;
    int count = 30;
    byte[] page = validIntPage(count, vectorSize);
    PforValuesReaderForInt reader = intReader(page, count);

    reader.skip(16);
    assertThat(reader.readInteger()).isEqualTo(16 * 7 + 3);
  }

  @Test
  public void skipAcrossVectorBoundaryLong() throws Exception {
    int vectorSize = 8;
    int count = 30;
    byte[] page = validLongPage(count, vectorSize);
    PforValuesReaderForLong reader = longReader(page, count);

    reader.skip(16);
    assertThat(reader.readLong()).isEqualTo(16 * 13 + 5L);
  }
}
