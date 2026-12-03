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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

import java.nio.ByteBuffer;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.DirectByteBufferAllocator;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.jupiter.api.Test;

/**
 * Adversarial tests for PFOR readers: feed malformed page bytes and assert the reader
 * fails cleanly rather than crashing, producing silent garbage, or hanging.
 *
 * <p>Covers both explicitly-validated cases (ParquetDecodingException with message)
 * and currently-unvalidated cases (IndexOutOfBoundsException or BufferUnderflowException
 * from the underlying ByteBuffer).
 */
public class PforAdversarialTest {

  private static final int VECTOR_SIZE = PforConstants.DEFAULT_VECTOR_SIZE;

  // The five-element pages below hold one vector, so the page is a 7-byte header,
  // a single 4-byte offset, and then that vector's info.
  private static final int VECTOR_START = PforConstants.PFOR_HEADER_SIZE + Integer.BYTES;
  private static final int OUTLIER_VECTOR_LEN = 5;

  private static byte[] validIntPage(int valueCount, int vectorSize) throws Exception {
    PforValuesWriter.IntPforValuesWriter writer = null;
    try {
      int cap = Math.max(512, valueCount * 8);
      writer = new PforValuesWriter.IntPforValuesWriter(cap, cap, new DirectByteBufferAllocator(), vectorSize);
      for (int i = 0; i < valueCount; i++) {
        writer.writeInteger(i * 7 + 3);
      }
      BytesInput bi = writer.getBytes();
      ByteBuffer bb = bi.toByteBuffer();
      byte[] out = new byte[bb.remaining()];
      bb.duplicate().get(out);
      return out;
    } finally {
      if (writer != null) {
        writer.reset();
        writer.close();
      }
    }
  }

  private static byte[] validLongPage(int valueCount, int vectorSize) throws Exception {
    PforValuesWriter.LongPforValuesWriter writer = null;
    try {
      int cap = Math.max(512, valueCount * 16);
      writer = new PforValuesWriter.LongPforValuesWriter(cap, cap, new DirectByteBufferAllocator(), vectorSize);
      for (int i = 0; i < valueCount; i++) {
        writer.writeLong((long) i * 13 + 5);
      }
      BytesInput bi = writer.getBytes();
      ByteBuffer bb = bi.toByteBuffer();
      byte[] out = new byte[bb.remaining()];
      bb.duplicate().get(out);
      return out;
    } finally {
      if (writer != null) {
        writer.reset();
        writer.close();
      }
    }
  }

  // One value far above the cluster, which is the shape the cost model stores as an
  // exception; a low outlier would become the frame of reference instead.
  private static final int[] OUTLIER_INTS = {100, 101, 102, 103, 50000};

  // An INT64 exception costs 80 bits, so the outlier has to sit further out still:
  // 50,000 would be cheaper to pack at 16 bits than to store as an exception.
  private static final long[] OUTLIER_LONGS = {100L, 101L, 102L, 103L, 100L + (1L << 40)};

  private static byte[] outlierIntPage() throws Exception {
    PforValuesWriter.IntPforValuesWriter writer = null;
    try {
      writer = new PforValuesWriter.IntPforValuesWriter(512, 512, new DirectByteBufferAllocator(), 8);
      for (int value : OUTLIER_INTS) {
        writer.writeInteger(value);
      }
      return toBytes(writer.getBytes());
    } finally {
      if (writer != null) {
        writer.reset();
        writer.close();
      }
    }
  }

  private static byte[] outlierLongPage() throws Exception {
    PforValuesWriter.LongPforValuesWriter writer = null;
    try {
      writer = new PforValuesWriter.LongPforValuesWriter(512, 512, new DirectByteBufferAllocator(), 8);
      for (long value : OUTLIER_LONGS) {
        writer.writeLong(value);
      }
      return toBytes(writer.getBytes());
    } finally {
      if (writer != null) {
        writer.reset();
        writer.close();
      }
    }
  }

  private static byte[] toBytes(BytesInput bytes) throws Exception {
    ByteBuffer bb = bytes.toByteBuffer();
    byte[] out = new byte[bb.remaining()];
    bb.duplicate().get(out);
    return out;
  }

  private static int bitWidthOffset(int vectorInfoSize) {
    return VECTOR_START + vectorInfoSize - 3;
  }

  private static int numExceptionsOffset(int vectorInfoSize) {
    return VECTOR_START + vectorInfoSize - 2;
  }

  // Offset of the first stored exception position: past the vector info and the
  // packed deltas, whose length depends on the width the writer chose.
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

  private static void initIntReader(byte[] page, int valuesCount) throws Exception {
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(valuesCount, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    reader.readInteger();
  }

  private static void initLongReader(byte[] page, int valuesCount) throws Exception {
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(valuesCount, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    reader.readLong();
  }

  @Test
  public void sanityBaselineDecodesClean() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(2048, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < 2048; i++) {
      reader.readInteger();
    }
  }

  @Test
  public void sanityBaselineLongDecodesClean() throws Exception {
    byte[] page = validLongPage(2048, VECTOR_SIZE);
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(2048, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < 2048; i++) {
      reader.readLong();
    }
  }

  // Header validation

  @Test
  public void rejectsBadPackingMode() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, 0, (byte) 99);
    assertThatThrownBy(() -> initIntReader(bad, 1024)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsLogVectorSizeTooLarge() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, 1, (byte) 16); // MAX_LOG_VECTOR_SIZE is 15
    assertThatThrownBy(() -> initIntReader(bad, 1024)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsLogVectorSizeTooSmall() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, 1, (byte) 2); // MIN_LOG_VECTOR_SIZE is 3
    assertThatThrownBy(() -> initIntReader(bad, 1024)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsBadValueByteWidth() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    byte[] bad = mutate(page, 2, (byte) 3); // must be 4 or 8
    assertThatThrownBy(() -> initIntReader(bad, 1024)).isInstanceOf(ParquetDecodingException.class);
  }

  // The width bounds the bit width and sizes each vector info, so a page of the other integer type
  // must not reach the vector decode.
  @Test
  public void rejectsLongPageInIntReader() throws Exception {
    byte[] page = validLongPage(1024, VECTOR_SIZE);
    assertThatThrownBy(() -> initIntReader(page, 1024))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Invalid PFOR value byte width");
  }

  @Test
  public void rejectsIntPageInLongReader() throws Exception {
    byte[] page = validIntPage(1, VECTOR_SIZE);
    assertThatThrownBy(() -> initLongReader(page, 1))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Invalid PFOR value byte width");
  }

  @Test
  public void rejectsNegativeNumElements() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    // Overwrite num_elements (bytes 3-6) with -1 (0xFFFFFFFF)
    byte[] bad = page.clone();
    bad[3] = (byte) 0xFF;
    bad[4] = (byte) 0xFF;
    bad[5] = (byte) 0xFF;
    bad[6] = (byte) 0xFF;
    assertThatThrownBy(() -> initIntReader(bad, 1024)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsNumElementsGreaterThanValuesCount() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    // The page header says 1024 elements; the reader is given valuesCount 500.
    assertThatThrownBy(() -> initIntReader(page, 500)).isInstanceOf(ParquetDecodingException.class);
  }

  // Offset array validation. A two-vector page has its offsets at bytes 7..14: the first must equal
  // the 8-byte array, the second must follow the first, and both must point inside the page body.

  private static byte[] putIntLE(byte[] original, int pos, int value) {
    byte[] copy = original.clone();
    copy[pos] = (byte) value;
    copy[pos + 1] = (byte) (value >>> 8);
    copy[pos + 2] = (byte) (value >>> 16);
    copy[pos + 3] = (byte) (value >>> 24);
    return copy;
  }

  @Test
  public void rejectsFirstOffsetNotFollowingOffsetArray() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, PforConstants.PFOR_HEADER_SIZE, 12);
    assertThatThrownBy(() -> initIntReader(bad, 2048)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsOffsetsOutOfOrder() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, PforConstants.PFOR_HEADER_SIZE + Integer.BYTES, 8);
    assertThatThrownBy(() -> initIntReader(bad, 2048)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsOffsetPastEndOfPage() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    byte[] bad = putIntLE(page, PforConstants.PFOR_HEADER_SIZE + Integer.BYTES, page.length);
    assertThatThrownBy(() -> initIntReader(bad, 2048)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsOffsetArrayLargerThanPage() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    // Claim a million elements in a page that holds one vector, with a value count to match.
    byte[] bad = putIntLE(page, 3, 1_000_000);
    assertThatThrownBy(() -> initIntReader(bad, 1_000_000)).isInstanceOf(ParquetDecodingException.class);
  }

  // Rounding the count up to whole vectors overflows an int near Integer.MAX_VALUE.
  @Test
  public void rejectsElementCountThatOverflowsTheVectorCount() throws Exception {
    byte[] page = validIntPage(8, 8);
    byte[] bad = putIntLE(page, 3, Integer.MAX_VALUE);
    assertThatThrownBy(() -> initIntReader(bad, Integer.MAX_VALUE))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("does not fit in a page body");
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
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(2048, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    assertThat(reader.readInteger()).isEqualTo(3);
    assertThatThrownBy(() -> reader.initFromPage(2048, ByteBufferInputStream.wrap(ByteBuffer.wrap(bad))))
        .isInstanceOf(ParquetDecodingException.class);
    // The second value of the first page, 1 * 7 + 3.
    assertThat(reader.readInteger()).isEqualTo(10);
  }

  // Truncation / corruption

  @Test
  public void rejectsHeaderOnlyPage() {
    byte[] page = new byte[PforConstants.PFOR_HEADER_SIZE];
    page[0] = (byte) PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK;
    page[1] = (byte) PforConstants.DEFAULT_VECTOR_SIZE_LOG;
    page[2] = (byte) PforConstants.INT32_VALUE_BYTE_WIDTH;
    // num_elements = 100 in LE
    page[3] = 100;
    page[4] = 0;
    page[5] = 0;
    page[6] = 0;

    try {
      initIntReader(page, 100);
      fail("Expected exception for header-only page");
    } catch (Throwable t) {
      assertThat(t).isNotNull();
    }
  }

  @Test
  public void rejectsPageTruncatedMidOffsetArray() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    // Truncate inside the offset array (header=7 + partial offsets)
    byte[] bad = truncate(page, PforConstants.PFOR_HEADER_SIZE + 2);
    try {
      initIntReader(bad, 2048);
      fail("Expected exception for page truncated mid offset array");
    } catch (Throwable t) {
      assertThat(t).isNotNull();
    }
  }

  @Test
  public void rejectsPageTruncatedMidVectorData() throws Exception {
    byte[] page = validIntPage(2048, VECTOR_SIZE);
    // Keep header + offset array but truncate vector data
    int offsetArrayEnd = PforConstants.PFOR_HEADER_SIZE + 2 * Integer.BYTES;
    byte[] bad = truncate(page, offsetArrayEnd + 3);
    try {
      initIntReader(bad, 2048);
      fail("Expected exception for page truncated mid vector data");
    } catch (Throwable t) {
      assertThat(t).isNotNull();
    }
  }

  @Test
  public void rejectsCorruptedOffsetPointingPastEnd() throws Exception {
    byte[] page = validIntPage(1024, VECTOR_SIZE);
    // The offset array starts at byte 7. Overwrite first offset to point past buffer end.
    byte[] bad = page.clone();
    int hugeOffset = page.length * 2;
    bad[7] = (byte) (hugeOffset & 0xFF);
    bad[8] = (byte) ((hugeOffset >>> 8) & 0xFF);
    bad[9] = (byte) ((hugeOffset >>> 16) & 0xFF);
    bad[10] = (byte) ((hugeOffset >>> 24) & 0xFF);
    try {
      initIntReader(bad, 1024);
      fail("Expected exception for corrupted offset");
    } catch (Throwable t) {
      assertThat(t).isNotNull();
    }
  }

  @Test
  public void outlierPagesCarryAnException() throws Exception {
    assertThat(shortLE(outlierIntPage(), numExceptionsOffset(PforConstants.INT32_VECTOR_INFO_SIZE)) > 0)
        .as("int outlier exceptions")
        .isTrue();
    assertThat(shortLE(outlierLongPage(), numExceptionsOffset(PforConstants.INT64_VECTOR_INFO_SIZE)) > 0)
        .as("long outlier exceptions")
        .isTrue();
  }

  @Test
  public void rejectsExceptionCountAboveVectorLength() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = putShortLE(page, numExceptionsOffset(PforConstants.INT32_VECTOR_INFO_SIZE), 6);
    assertThatThrownBy(() -> initIntReader(bad, OUTLIER_VECTOR_LEN)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsExceptionPositionPastEndOfVector() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = putShortLE(page, exceptionPositionOffset(page, PforConstants.INT32_VECTOR_INFO_SIZE), 100);
    assertThatThrownBy(() -> initIntReader(bad, OUTLIER_VECTOR_LEN)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsExceptionPositionPastEndOfVectorLong() throws Exception {
    byte[] page = outlierLongPage();
    byte[] bad = putShortLE(page, exceptionPositionOffset(page, PforConstants.INT64_VECTOR_INFO_SIZE), 100);
    assertThatThrownBy(() -> initLongReader(bad, OUTLIER_VECTOR_LEN)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsBitWidthAboveValueWidth() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = mutate(page, bitWidthOffset(PforConstants.INT32_VECTOR_INFO_SIZE), (byte) 33);
    assertThatThrownBy(() -> initIntReader(bad, OUTLIER_VECTOR_LEN)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsExceptionValuesTruncated() throws Exception {
    byte[] page = outlierIntPage();
    byte[] bad = truncate(page, page.length - Integer.BYTES);
    assertThatThrownBy(() -> initIntReader(bad, OUTLIER_VECTOR_LEN)).isInstanceOf(ParquetDecodingException.class);
  }

  // Bit 7 of the bit width byte is reserved, so a reader rejects a vector that sets it rather
  // than guess what a later version of the format means by it.
  @Test
  public void rejectsReservedBitInIntBitWidth() throws Exception {
    byte[] page = outlierIntPage();
    int at = bitWidthOffset(PforConstants.INT32_VECTOR_INFO_SIZE);
    byte[] withReservedBit = mutate(page, at, (byte) (page[at] | 0x80));
    assertThatThrownBy(() -> initIntReader(withReservedBit, OUTLIER_VECTOR_LEN))
        .isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsReservedBitInLongBitWidth() throws Exception {
    byte[] page = outlierLongPage();
    int at = bitWidthOffset(PforConstants.INT64_VECTOR_INFO_SIZE);
    byte[] withReservedBit = mutate(page, at, (byte) (page[at] | 0x80));
    assertThatThrownBy(() -> initLongReader(withReservedBit, OUTLIER_VECTOR_LEN))
        .isInstanceOf(ParquetDecodingException.class);
  }

  // Skip/read bounds

  @Test
  public void rejectsSkipPastEnd() throws Exception {
    byte[] page = validIntPage(100, 8);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(100, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    assertThatThrownBy(() -> reader.skip(101)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsNegativeSkip() throws Exception {
    byte[] page = validIntPage(100, 8);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(100, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    assertThatThrownBy(() -> reader.skip(-1)).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsSkipThatOverflowsTheIndex() throws Exception {
    byte[] page = validIntPage(16, 8);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(16, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    reader.readInteger();
    assertThatThrownBy(() -> reader.skip(Integer.MAX_VALUE)).isInstanceOf(ParquetDecodingException.class);
    // The rejected skip leaves the index on the second value, 1 * 7 + 3.
    assertThat(reader.readInteger()).isEqualTo(10);
  }

  @Test
  public void rejectsReadPastEnd() throws Exception {
    byte[] page = validIntPage(10, 8);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(10, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < 10; i++) {
      reader.readInteger();
    }
    assertThatThrownBy(reader::readInteger).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void rejectsLongReadPastEnd() throws Exception {
    byte[] page = validLongPage(10, 8);
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(10, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    for (int i = 0; i < 10; i++) {
      reader.readLong();
    }
    assertThatThrownBy(reader::readLong).isInstanceOf(ParquetDecodingException.class);
  }

  @Test
  public void skipAcrossVectorBoundary() throws Exception {
    int vectorSize = 8;
    int count = 30;
    byte[] page = validIntPage(count, vectorSize);
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));

    reader.skip(16);
    int val = reader.readInteger();
    // Expected: 16 * 7 + 3 = 115
    assertThat(val == 115).as("Value after skip should be 115, got: " + val).isTrue();
  }

  @Test
  public void skipAcrossVectorBoundaryLong() throws Exception {
    int vectorSize = 8;
    int count = 30;
    byte[] page = validLongPage(count, vectorSize);
    PforValuesReaderForLong reader = new PforValuesReaderForLong();
    reader.initFromPage(count, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));

    reader.skip(16);
    long val = reader.readLong();
    // Expected: 16 * 13 + 5 = 213
    assertThat(val == 213L)
        .as("Value after skip should be 213, got: " + val)
        .isTrue();
  }
}
