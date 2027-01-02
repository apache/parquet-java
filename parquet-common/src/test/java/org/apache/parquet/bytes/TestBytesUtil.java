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
package org.apache.parquet.bytes;

import static org.apache.parquet.bytes.BytesUtils.getWidthFromMaxInt;
import static org.apache.parquet.bytes.BytesUtils.getWidthFromMaxLong;
import static org.apache.parquet.bytes.BytesUtils.readUnsignedByte;
import static org.apache.parquet.bytes.BytesUtils.readUnsignedShortLittleEndian;
import static org.apache.parquet.bytes.BytesUtils.readUnsignedVarInt;
import static org.apache.parquet.bytes.BytesUtils.readUnsignedVarLong;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.jupiter.api.Test;

public class TestBytesUtil {

  @Test
  public void testWidth() {
    assertThat(getWidthFromMaxInt(0)).isEqualTo(0);
    assertThat(getWidthFromMaxInt(1)).isEqualTo(1);
    assertThat(getWidthFromMaxInt(2)).isEqualTo(2);
    assertThat(getWidthFromMaxInt(3)).isEqualTo(2);
    assertThat(getWidthFromMaxInt(4)).isEqualTo(3);
    assertThat(getWidthFromMaxInt(5)).isEqualTo(3);
    assertThat(getWidthFromMaxInt(6)).isEqualTo(3);
    assertThat(getWidthFromMaxInt(7)).isEqualTo(3);
    assertThat(getWidthFromMaxInt(8)).isEqualTo(4);
    assertThat(getWidthFromMaxInt(15)).isEqualTo(4);
    assertThat(getWidthFromMaxInt(16)).isEqualTo(5);
    assertThat(getWidthFromMaxInt(31)).isEqualTo(5);
    assertThat(getWidthFromMaxInt(32)).isEqualTo(6);
    assertThat(getWidthFromMaxInt(63)).isEqualTo(6);
    assertThat(getWidthFromMaxInt(64)).isEqualTo(7);
    assertThat(getWidthFromMaxInt(127)).isEqualTo(7);
    assertThat(getWidthFromMaxInt(128)).isEqualTo(8);
    assertThat(getWidthFromMaxInt(255)).isEqualTo(8);
  }

  @Test
  public void testWidthLong() {
    assertThat(getWidthFromMaxLong(0L)).isZero();
    assertThat(getWidthFromMaxLong(1L)).isEqualTo(1);
    assertThat(getWidthFromMaxLong(2L)).isEqualTo(2);
    assertThat(getWidthFromMaxLong(3L)).isEqualTo(2);
    assertThat(getWidthFromMaxLong(4L)).isEqualTo(3);
    assertThat(getWidthFromMaxLong(255L)).isEqualTo(8);
    assertThat(getWidthFromMaxLong(256L)).isEqualTo(9);
    assertThat(getWidthFromMaxLong(65535L)).isEqualTo(16);
    assertThat(getWidthFromMaxLong((long) Integer.MAX_VALUE)).isEqualTo(31);
    // Beyond the int range, where getWidthFromMaxInt cannot be used
    assertThat(getWidthFromMaxLong(1L << 32)).isEqualTo(33);
    assertThat(getWidthFromMaxLong(Long.MAX_VALUE)).isEqualTo(63);
    // A negative bound has the sign bit set, so it occupies the full 64 bits
    assertThat(getWidthFromMaxLong(-1L)).isEqualTo(64);
  }

  @Test
  public void testReadUnsignedByte() {
    ByteBuffer buf = ByteBuffer.wrap(new byte[] {0, 0x7f, (byte) 0x80, (byte) 0xff});
    assertThat(readUnsignedByte(buf, 0)).isZero();
    assertThat(readUnsignedByte(buf, 1)).isEqualTo(127);
    assertThat(readUnsignedByte(buf, 2)).isEqualTo(128);
    assertThat(readUnsignedByte(buf, 3)).isEqualTo(255);
    // The offset is absolute, so the buffer's position doesn't matter
    buf.position(3);
    assertThat(readUnsignedByte(buf, 2)).isEqualTo(128);
  }

  @Test
  public void testReadUnsignedShortLittleEndian() {
    byte[] bytes = {0, 0, (byte) 0xff, 0x7f, 0, (byte) 0x80, (byte) 0xff, (byte) 0xff, 0x34, 0x12};
    for (ByteOrder order : new ByteOrder[] {ByteOrder.LITTLE_ENDIAN, ByteOrder.BIG_ENDIAN}) {
      ByteBuffer buf = ByteBuffer.wrap(bytes).order(order);
      assertThat(readUnsignedShortLittleEndian(buf, 0))
          .as("order=%s", order)
          .isZero();
      assertThat(readUnsignedShortLittleEndian(buf, 2))
          .as("order=%s", order)
          .isEqualTo(32767);
      assertThat(readUnsignedShortLittleEndian(buf, 4))
          .as("order=%s", order)
          .isEqualTo(32768);
      assertThat(readUnsignedShortLittleEndian(buf, 6))
          .as("order=%s", order)
          .isEqualTo(65535);
      assertThat(readUnsignedShortLittleEndian(buf, 8))
          .as("order=%s", order)
          .isEqualTo(0x1234);
      assertThat(readUnsignedShortLittleEndian(buf, 3))
          .as("order=%s", order)
          .isEqualTo(0x007f);
    }
  }

  @Test
  public void testReadUnsignedVarInt() throws IOException {
    assertThat(readUnsignedVarInt(boundedStream(0xac, 0x02))).isEqualTo(300);
    assertThatThrownBy(() -> readUnsignedVarInt(boundedStream())).isInstanceOf(EOFException.class);
    assertThatThrownBy(() -> readUnsignedVarInt(boundedStream(0x80))).isInstanceOf(EOFException.class);
  }

  @Test
  public void testReadUnsignedVarLong() throws IOException {
    assertThat(readUnsignedVarLong(boundedStream(0x80, 0x80, 0x80, 0x80, 0x10)))
        .isEqualTo(1L << 32);
    assertThatThrownBy(() -> readUnsignedVarLong(boundedStream())).isInstanceOf(EOFException.class);
    assertThatThrownBy(() -> readUnsignedVarLong(boundedStream(0x80))).isInstanceOf(EOFException.class);
  }

  // Fail fast if a reader retries after EOF.
  private static InputStream boundedStream(int... bytes) {
    return new InputStream() {
      private int position;

      @Override
      public int read() {
        if (position > bytes.length) {
          throw new AssertionError("Unexpected read after EOF");
        }
        int index = position++;
        return index == bytes.length ? -1 : bytes[index];
      }
    };
  }
}
