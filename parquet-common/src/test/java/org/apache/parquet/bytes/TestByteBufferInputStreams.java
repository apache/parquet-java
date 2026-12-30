/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.parquet.bytes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

public abstract class TestByteBufferInputStreams {
  static final int DATA_LENGTH = 35;

  protected abstract ByteBufferInputStream newStream();

  protected abstract void checkOriginalData();

  @Test
  public void testRead0() throws Exception {
    byte[] bytes = new byte[0];

    ByteBufferInputStream stream = newStream();

    assertThat(stream.read(bytes)).as("Should read 0 bytes").isEqualTo(0);

    int bytesRead = stream.read(new byte[100]);
    assertThat(bytesRead).as("Should read to end of stream").isLessThan(100);

    assertThat(stream.read(bytes))
        .as("Should read 0 bytes at end of stream")
        .isEqualTo(0);
  }

  @Test
  public void testReadAll() throws Exception {
    byte[] bytes = new byte[35];

    ByteBufferInputStream stream = newStream();

    int bytesRead = stream.read(bytes);
    assertThat(bytesRead).as("Should read the entire buffer").isEqualTo(bytes.length);

    for (int i = 0; i < bytes.length; i += 1) {
      assertThat(bytes[i]).as("Byte i should be i").isEqualTo((byte) i);
      assertThat(stream.position()).as("Should advance position").isEqualTo(35);
    }

    assertThat(stream.available())
        .as("Should have no more remaining content")
        .isEqualTo(0);

    assertThat(stream.read(bytes)).as("Should return -1 at end of stream").isEqualTo(-1);

    assertThat(stream.available())
        .as("Should have no more remaining content")
        .isEqualTo(0);

    checkOriginalData();
  }

  @Test
  public void testSmallReads() throws Exception {
    for (int size = 1; size < 36; size += 1) {
      byte[] bytes = new byte[size];

      ByteBufferInputStream stream = newStream();
      long length = stream.available();

      int lastBytesRead = bytes.length;
      for (int offset = 0; offset < length; offset += bytes.length) {
        assertThat(lastBytesRead).as("Should read requested len").isEqualTo(bytes.length);

        lastBytesRead = stream.read(bytes, 0, bytes.length);

        assertThat(stream.position()).as("Should advance position").isEqualTo(offset + lastBytesRead);

        // validate the bytes that were read
        for (int i = 0; i < lastBytesRead; i += 1) {
          assertThat(bytes[i]).as("Byte i should be i").isEqualTo((byte) (offset + i));
        }
      }

      assertThat(lastBytesRead % bytes.length)
          .as("Should read fewer bytes at end of buffer")
          .isEqualTo(length % bytes.length);

      assertThat(stream.available())
          .as("Should have no more remaining content")
          .isEqualTo(0);

      assertThat(stream.read(bytes))
          .as("Should return -1 at end of stream")
          .isEqualTo(-1);

      assertThat(stream.available())
          .as("Should have no more remaining content")
          .isEqualTo(0);
    }

    checkOriginalData();
  }

  @Test
  public void testPartialBufferReads() throws Exception {
    for (int size = 1; size < 35; size += 1) {
      byte[] bytes = new byte[33];

      ByteBufferInputStream stream = newStream();

      int lastBytesRead = size;
      for (int offset = 0; offset < bytes.length; offset += size) {
        assertThat(lastBytesRead).as("Should read requested len").isEqualTo(size);

        lastBytesRead = stream.read(bytes, offset, Math.min(size, bytes.length - offset));

        assertThat(stream.position())
            .as("Should advance position")
            .isEqualTo(lastBytesRead > 0 ? offset + lastBytesRead : offset);
      }

      assertThat(lastBytesRead % size)
          .as("Should read fewer bytes at end of buffer")
          .isEqualTo(bytes.length % size);

      for (int i = 0; i < bytes.length; i += 1) {
        assertThat(bytes[i]).as("Byte i should be i").isEqualTo((byte) i);
      }

      assertThat(stream.available())
          .as("Should have no more remaining content")
          .isEqualTo(2);

      assertThat(stream.read(bytes)).as("Should return 2 more bytes").isEqualTo(2);

      assertThat(stream.available())
          .as("Should have no more remaining content")
          .isEqualTo(0);

      assertThat(stream.read(bytes))
          .as("Should return -1 at end of stream")
          .isEqualTo(-1);

      assertThat(stream.available())
          .as("Should have no more remaining content")
          .isEqualTo(0);
    }

    checkOriginalData();
  }

  @Test
  public void testReadByte() throws Exception {
    final ByteBufferInputStream stream = newStream();
    int length = stream.available();

    for (int i = 0; i < length; i += 1) {
      assertThat(stream.position()).as("Position should increment").isEqualTo(i);
      assertThat(stream.read()).isEqualTo(i);
    }

    assertThatThrownBy(stream::read).isInstanceOf(EOFException.class);

    checkOriginalData();
  }

  @Test
  public void testSlice() throws Exception {
    ByteBufferInputStream stream = newStream();
    int length = stream.available();

    ByteBuffer empty = stream.slice(0);
    assertThat(empty).as("slice(0) should produce a non-null buffer").isNotNull();
    assertThat(empty.remaining())
        .as("slice(0) should produce an empty buffer")
        .isEqualTo(0);

    assertThat(stream.position()).as("Position should be at start").isEqualTo(0);

    int i = 0;
    while (stream.available() > 0) {
      int bytesToSlice = Math.min(stream.available(), 10);
      ByteBuffer buffer = stream.slice(bytesToSlice);

      for (int j = 0; j < bytesToSlice; j += 1) {
        assertThat((int) buffer.get()).as("Data should be correct").isEqualTo(i + j);
      }

      i += bytesToSlice;
    }

    assertThat(stream.position()).as("Position should be at end").isEqualTo(length);

    checkOriginalData();
  }

  @Test
  public void testSliceBuffers0() throws Exception {
    ByteBufferInputStream stream = newStream();

    assertThat(stream.sliceBuffers(0)).as("Should return an empty list").isEmpty();
  }

  @Test
  public void testWholeSliceBuffers() throws Exception {
    final ByteBufferInputStream stream = newStream();
    final int length = stream.available();

    List<ByteBuffer> buffers = stream.sliceBuffers(stream.available());

    assertThat(stream.position()).as("Should consume all buffers").isEqualTo(length);

    assertThatThrownBy(() -> stream.sliceBuffers(length)).isInstanceOf(EOFException.class);

    ByteBufferInputStream copy = ByteBufferInputStream.wrap(buffers);
    for (int i = 0; i < length; i += 1) {
      assertThat(copy.read()).as("Slice should have identical data").isEqualTo(i);
    }

    checkOriginalData();
  }

  @Test
  public void testSliceBuffersCoverage() throws Exception {
    for (int size = 1; size < 36; size += 1) {
      ByteBufferInputStream stream = newStream();
      int length = stream.available();

      List<ByteBuffer> buffers = new ArrayList<>();
      while (stream.available() > 0) {
        buffers.addAll(stream.sliceBuffers(Math.min(size, stream.available())));
      }

      assertThat(stream.position()).as("Should consume all content").isEqualTo(length);

      ByteBufferInputStream newStream = new MultiBufferInputStream(buffers);

      for (int i = 0; i < length; i += 1) {
        assertThat(newStream.read()).as("Data should be correct").isEqualTo(i);
      }
    }

    checkOriginalData();
  }

  @Test
  public void testSliceBuffersModification() throws Exception {
    ByteBufferInputStream stream = newStream();
    int length = stream.available();

    int sliceLength = 5;
    List<ByteBuffer> buffers = stream.sliceBuffers(sliceLength);
    assertThat(stream.available()).as("Should advance the original stream").isEqualTo(length - sliceLength);
    assertThat(stream.position())
        .as("Should advance the original stream position")
        .isEqualTo(sliceLength);

    assertThat(buffers).as("Should return a slice of the first buffer").hasSize(1);

    ByteBuffer buffer = buffers.get(0);
    assertThat(buffer.remaining()).as("Should have requested bytes").isEqualTo(sliceLength);

    // read the buffer one past the returned limit. this should not change the
    // next value in the original stream
    buffer.limit(sliceLength + 1);
    for (int i = 0; i < sliceLength + 1; i += 1) {
      assertThat((int) buffer.get()).as("Should have correct data").isEqualTo(i);
    }

    assertThat(stream.position())
        .as("Reading a slice shouldn't advance the original stream")
        .isEqualTo(sliceLength);
    assertThat(stream.read())
        .as("Reading a slice shouldn't change the underlying data")
        .isEqualTo(sliceLength);

    // change the underlying data buffer
    buffer.limit(sliceLength + 2);
    int originalValue = buffer.duplicate().get();
    ByteBuffer undoBuffer = buffer.duplicate();

    try {
      buffer.put((byte) 255);

      assertThat(stream.position())
          .as("Writing to a slice shouldn't advance the original stream")
          .isEqualTo(sliceLength + 1);
      assertThat(stream.read())
          .as("Writing to a slice should change the underlying data")
          .isEqualTo(255);
    } finally {
      undoBuffer.put((byte) originalValue);
    }
  }

  @Test
  public void testSkip() throws Exception {
    ByteBufferInputStream stream = newStream();

    while (stream.available() > 0) {
      int bytesToSkip = Math.min(stream.available(), 10);
      assertThat(stream.skip(bytesToSkip))
          .as("Should skip all, regardless of backing buffers")
          .isEqualTo(bytesToSkip);
    }

    stream = newStream();
    assertThat(stream.skip(0)).isEqualTo(0);

    int length = stream.available();
    assertThat(stream.skip(length + 10))
        .as("Should stop at end when out of bytes")
        .isEqualTo(length);
    assertThat(stream.skip(10)).as("Should return -1 when at end").isEqualTo(-1);
  }

  @Test
  public void testSkipFully() throws Exception {
    ByteBufferInputStream stream = newStream();

    long lastPosition = 0;
    while (stream.available() > 0) {
      int bytesToSkip = Math.min(stream.available(), 10);

      stream.skipFully(bytesToSkip);

      assertThat(stream.position() - lastPosition)
          .as("Should skip all, regardless of backing buffers")
          .isEqualTo(bytesToSkip);

      lastPosition = stream.position();
    }

    final ByteBufferInputStream stream2 = newStream();
    stream2.skipFully(0);
    assertThat(stream2.position()).isEqualTo(0);

    final int length = stream2.available();
    assertThatThrownBy(() -> stream2.skipFully(length + 10))
        .isInstanceOf(EOFException.class)
        .hasMessage("Not enough bytes to skip: 35 < 45");
  }

  @Test
  public void testMark() throws Exception {
    ByteBufferInputStream stream = newStream();

    stream.read(new byte[7]);
    stream.mark(100);

    long mark = stream.position();

    byte[] expected = new byte[100];
    int expectedBytesRead = stream.read(expected);

    long end = stream.position();

    stream.reset();

    assertThat(stream.position()).as("Position should return to the mark").isEqualTo(mark);

    byte[] afterReset = new byte[100];
    int bytesReadAfterReset = stream.read(afterReset);

    assertThat(bytesReadAfterReset)
        .as("Should read the same number of bytes")
        .isEqualTo(expectedBytesRead);

    assertThat(stream.position()).as("Read should end at the same position").isEqualTo(end);

    assertThat(afterReset).as("Content should be equal").isEqualTo(expected);
  }

  @Test
  public void testMarkTwice() throws Exception {
    ByteBufferInputStream stream = newStream();

    stream.read(new byte[7]);
    stream.mark(1);
    stream.mark(100);

    long mark = stream.position();

    byte[] expected = new byte[100];
    int expectedBytesRead = stream.read(expected);

    long end = stream.position();

    stream.reset();

    assertThat(stream.position()).as("Position should return to the mark").isEqualTo(mark);

    byte[] afterReset = new byte[100];
    int bytesReadAfterReset = stream.read(afterReset);

    assertThat(bytesReadAfterReset)
        .as("Should read the same number of bytes")
        .isEqualTo(expectedBytesRead);

    assertThat(stream.position()).as("Read should end at the same position").isEqualTo(end);

    assertThat(afterReset).as("Content should be equal").isEqualTo(expected);
  }

  @Test
  public void testMarkAtStart() throws Exception {
    ByteBufferInputStream stream = newStream();

    stream.mark(100);

    long mark = stream.position();

    byte[] expected = new byte[10];
    assertThat(stream.read(expected)).as("Should read 10 bytes").isEqualTo(10);

    long end = stream.position();

    stream.reset();

    assertThat(stream.position()).as("Position should return to the mark").isEqualTo(mark);

    byte[] afterReset = new byte[10];
    assertThat(stream.read(afterReset)).as("Should read 10 bytes").isEqualTo(10);

    assertThat(stream.position()).as("Read should end at the same position").isEqualTo(end);

    assertThat(afterReset).as("Content should be equal").isEqualTo(expected);
  }

  @Test
  public void testMarkAtEnd() throws Exception {
    ByteBufferInputStream stream = newStream();

    int bytesRead = stream.read(new byte[100]);
    assertThat(bytesRead).as("Should read to end of stream").isLessThan(100);

    stream.mark(100);

    long mark = stream.position();

    byte[] expected = new byte[10];
    assertThat(stream.read(expected)).as("Should read 0 bytes").isEqualTo(-1);

    long end = stream.position();

    stream.reset();

    assertThat(stream.position()).as("Position should return to the mark").isEqualTo(mark);

    byte[] afterReset = new byte[10];
    assertThat(stream.read(afterReset)).as("Should read 0 bytes").isEqualTo(-1);

    assertThat(stream.position()).as("Read should end at the same position").isEqualTo(end);

    assertThat(afterReset).as("Content should be equal").isEqualTo(expected);
  }

  @Test
  public void testMarkUnset() {
    final ByteBufferInputStream stream = newStream();

    assertThatThrownBy(stream::reset).isInstanceOf(IOException.class).hasMessageContaining("No mark defined");
  }

  @Test
  public void testMarkAndResetTwiceOverSameRange() throws Exception {
    final ByteBufferInputStream stream = newStream();

    byte[] expected = new byte[6];
    stream.mark(10);
    assertThat(stream.read(expected)).as("Should read expected bytes").isEqualTo(expected.length);

    stream.reset();
    stream.mark(10);

    byte[] firstRead = new byte[6];
    assertThat(stream.read(firstRead)).as("Should read firstRead bytes").isEqualTo(firstRead.length);

    stream.reset();

    byte[] secondRead = new byte[6];
    assertThat(stream.read(secondRead)).as("Should read secondRead bytes").isEqualTo(secondRead.length);

    assertThat(firstRead).as("First read should be correct").isEqualTo(expected);

    assertThat(secondRead).as("Second read should be correct").isEqualTo(expected);
  }

  @Test
  public void testMarkLimit() throws Exception {
    final ByteBufferInputStream stream = newStream();

    stream.mark(5);
    assertThat(stream.read(new byte[5])).as("Should read 5 bytes").isEqualTo(5);

    stream.reset();

    assertThat(stream.read(new byte[6])).as("Should read 6 bytes").isEqualTo(6);

    assertThatThrownBy(stream::reset).isInstanceOf(IOException.class).hasMessageContaining("No mark defined");
  }

  @Test
  public void testMarkDoubleReset() throws Exception {
    final ByteBufferInputStream stream = newStream();

    stream.mark(5);
    assertThat(stream.read(new byte[5])).as("Should read 5 bytes").isEqualTo(5);

    stream.reset();

    assertThatThrownBy(stream::reset).isInstanceOf(IOException.class).hasMessageContaining("No mark defined");
  }

  @Test
  public void testToByteBuffer() {
    final ByteBufferInputStream stream = newStream();

    ByteBuffer buffer = stream.toByteBuffer();
    for (int i = 0; i < DATA_LENGTH; ++i) {
      assertThat((int) buffer.get()).isEqualTo(i);
    }
  }

  @Test
  public void testReadInvalidArgumentsDoNotMutateState() throws Exception {
    assertInvalidReadsRejected(newStream());
    checkOriginalData();
  }

  @Test
  public void testReadInvalidArgumentsAtEndOfStream() throws Exception {
    ByteBufferInputStream stream = newStream();
    byte[] consumed = new byte[Math.toIntExact(stream.available())];
    assertThat(stream.read(consumed)).as("Should drain the stream").isEqualTo(consumed.length);
    assertThat(stream.available()).as("Should be at end of stream").isZero();

    assertInvalidReadsRejected(stream);

    // a zero-length read at a valid offset must still succeed at end of stream
    long position = stream.position();
    byte[] dest = new byte[4];
    assertThat(stream.read(dest, dest.length, 0))
        .as("Should read 0 bytes at end of stream")
        .isZero();
    assertThat(stream.position()).as("Position should not change").isEqualTo(position);
    assertThat(dest).as("Destination should not be modified").containsExactly(new byte[4]);

    checkOriginalData();
  }

  private void assertInvalidReadsRejected(ByteBufferInputStream stream) throws IOException {
    byte[] dest = new byte[4];
    Arrays.fill(dest, (byte) 0x5A);

    // offset + length extends past the end of the destination array
    assertReadRejected(stream, dest, 0, dest.length + 1, IndexOutOfBoundsException.class);
    assertReadRejected(stream, new byte[1], 0, 2, IndexOutOfBoundsException.class);
    // negative offset and length
    assertReadRejected(stream, dest, -1, 1, IndexOutOfBoundsException.class);
    assertReadRejected(stream, dest, 0, -1, IndexOutOfBoundsException.class);
    // zero length at an invalid offset
    assertReadRejected(stream, dest, dest.length + 1, 0, IndexOutOfBoundsException.class);
    assertReadRejected(stream, dest, -1, 0, IndexOutOfBoundsException.class);

    // a null destination must be rejected before any state changes
    long positionBefore = stream.position();
    int availableBefore = stream.available();
    assertThatThrownBy(() -> stream.read((byte[]) null, 0, 0))
        .as("Should reject a null destination")
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> stream.read((byte[]) null))
        .as("Should reject a null destination")
        .isInstanceOf(NullPointerException.class);
    assertThat(stream.position()).as("Position should not change").isEqualTo(positionBefore);
    assertThat(stream.available()).as("Available should not change").isEqualTo(availableBefore);

    checkOriginalData();
  }

  private static void assertReadRejected(
      ByteBufferInputStream stream, byte[] dest, int offset, int length, Class<? extends Throwable> expected) {
    byte[] expectedDest = dest.clone();
    long positionBefore = stream.position();
    int availableBefore = stream.available();

    assertThatThrownBy(() -> stream.read(dest, offset, length))
        .as("read(offset=%d, length=%d, dest.length=%d) should fail", offset, length, dest.length)
        .isInstanceOf(expected);

    assertThat(dest).as("Destination should not be modified").containsExactly(expectedDest);
    assertThat(stream.position()).as("Position should not change").isEqualTo(positionBefore);
    assertThat(stream.available()).as("Available should not change").isEqualTo(availableBefore);
  }
}
