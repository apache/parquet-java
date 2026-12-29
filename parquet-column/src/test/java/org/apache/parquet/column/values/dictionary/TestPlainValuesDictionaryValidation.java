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
package org.apache.parquet.column.values.dictionary;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.values.dictionary.PlainValuesDictionary.PlainBinaryDictionary;
import org.apache.parquet.column.values.dictionary.PlainValuesDictionary.PlainBooleanDictionary;
import org.apache.parquet.column.values.dictionary.PlainValuesDictionary.PlainDoubleDictionary;
import org.apache.parquet.column.values.dictionary.PlainValuesDictionary.PlainFloatDictionary;
import org.apache.parquet.column.values.dictionary.PlainValuesDictionary.PlainIntegerDictionary;
import org.apache.parquet.column.values.dictionary.PlainValuesDictionary.PlainLongDictionary;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Test;

public class TestPlainValuesDictionaryValidation {

  @Test
  void rejectsOversizedInt32DictionaryBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[4]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor descriptor = descriptor(PrimitiveTypeName.INT32, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsOversizedInt64DictionaryBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[8]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor descriptor = descriptor(PrimitiveTypeName.INT64, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsOversizedFloatDictionaryBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[4]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor descriptor = descriptor(PrimitiveTypeName.FLOAT, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsOversizedDoubleDictionaryBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[8]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor descriptor = descriptor(PrimitiveTypeName.DOUBLE, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsOversizedBinaryDictionaryBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[4]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor descriptor = descriptor(PrimitiveTypeName.BINARY, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsOversizedFixedLenByteArrayAndInt96DictionariesBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[12]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor flbaDescriptor = descriptor(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, 12);
    ColumnDescriptor int96Descriptor = descriptor(PrimitiveTypeName.INT96, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(flbaDescriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(int96Descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsOversizedBooleanDictionaryBeforeAllocation() {
    DictionaryPage page = new DictionaryPage(BytesInput.from(new byte[1]), Integer.MAX_VALUE, Encoding.PLAIN);
    ColumnDescriptor descriptor = descriptor(PrimitiveTypeName.BOOLEAN, 0);

    assertThatThrownBy(() -> Encoding.PLAIN.initDictionary(descriptor, page))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessageContaining("Dictionary size");
  }

  @Test
  void rejectsTruncatedPayloadByOneByteAcrossAllPlainDictionaries() {
    assertThatThrownBy(() ->
            new PlainIntegerDictionary(new DictionaryPage(BytesInput.from(new byte[7]), 2, Encoding.PLAIN)))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 2 requires at least 8 bytes, but dictionary page has only 7 bytes");
    assertThatThrownBy(() ->
            new PlainFloatDictionary(new DictionaryPage(BytesInput.from(new byte[7]), 2, Encoding.PLAIN)))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 2 requires at least 8 bytes, but dictionary page has only 7 bytes");
    assertThatThrownBy(() ->
            new PlainLongDictionary(new DictionaryPage(BytesInput.from(new byte[15]), 2, Encoding.PLAIN)))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 2 requires at least 16 bytes, but dictionary page has only 15 bytes");
    assertThatThrownBy(() ->
            new PlainDoubleDictionary(new DictionaryPage(BytesInput.from(new byte[15]), 2, Encoding.PLAIN)))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 2 requires at least 16 bytes, but dictionary page has only 15 bytes");
    assertThatThrownBy(() ->
            new PlainBinaryDictionary(new DictionaryPage(BytesInput.from(new byte[7]), 2, Encoding.PLAIN)))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 2 requires at least 8 bytes, but dictionary page has only 7 bytes");
    assertThatThrownBy(() -> new PlainBinaryDictionary(
            new DictionaryPage(BytesInput.from(new byte[9]), 2, Encoding.PLAIN), 5))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 2 requires at least 10 bytes, but dictionary page has only 9 bytes");
    assertThatThrownBy(() ->
            new PlainBooleanDictionary(new DictionaryPage(BytesInput.from(new byte[1]), 9, Encoding.PLAIN)))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Dictionary size 9 requires at least 2 bytes, but dictionary page has only 1 bytes");
  }

  @Test
  void rejectsNegativeDictionarySize() {
    DictionaryPage negativeOne = new DictionaryPage(BytesInput.from(new byte[8]), -1, Encoding.PLAIN);
    DictionaryPage minInt = new DictionaryPage(BytesInput.from(new byte[8]), Integer.MIN_VALUE, Encoding.PLAIN);

    assertThatThrownBy(() -> new PlainIntegerDictionary(negativeOne))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Invalid negative dictionary size: -1");
    assertThatThrownBy(() -> new PlainBinaryDictionary(negativeOne))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Invalid negative dictionary size: -1");
    assertThatThrownBy(() -> new PlainBooleanDictionary(negativeOne))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Invalid negative dictionary size: -1");
    assertThatThrownBy(() -> new PlainIntegerDictionary(minInt))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage("Invalid negative dictionary size: " + Integer.MIN_VALUE);
  }

  @Test
  void rejectsNonPositiveFixedBinaryLengthBeforeSizeValidation() {
    DictionaryPage oversized = new DictionaryPage(BytesInput.from(new byte[4]), Integer.MAX_VALUE, Encoding.PLAIN);
    DictionaryPage empty = new DictionaryPage(BytesInput.from(new byte[0]), 0, Encoding.PLAIN);

    assertThatThrownBy(() -> new PlainBinaryDictionary(oversized, 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid byte array length: 0");
    assertThatThrownBy(() -> new PlainBinaryDictionary(empty, -1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid byte array length: -1");
  }

  @Test
  void acceptsExactFitAndEmptyDictionaries() throws IOException {
    ByteBuffer intBytes =
        ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putInt(42).putInt(-7);
    Dictionary intDict =
        new PlainIntegerDictionary(new DictionaryPage(BytesInput.from(intBytes.array()), 2, Encoding.PLAIN));
    assertThat(intDict.getMaxId()).isEqualTo(1);
    assertThat(intDict.decodeToInt(0)).isEqualTo(42);
    assertThat(intDict.decodeToInt(1)).isEqualTo(-7);

    Dictionary emptyBinaryDict =
        new PlainBinaryDictionary(new DictionaryPage(BytesInput.from(new byte[0]), 0, Encoding.PLAIN));
    assertThat(emptyBinaryDict.getMaxId()).isEqualTo(-1);

    Dictionary emptyFixedBinaryDict =
        new PlainBinaryDictionary(new DictionaryPage(BytesInput.from(new byte[0]), 0, Encoding.PLAIN), 4);
    assertThat(emptyFixedBinaryDict.getMaxId()).isEqualTo(-1);

    Dictionary emptyBoolDict =
        new PlainBooleanDictionary(new DictionaryPage(BytesInput.from(new byte[0]), 0, Encoding.PLAIN));
    assertThat(emptyBoolDict.getMaxId()).isEqualTo(-1);

    Dictionary boolDict = new PlainBooleanDictionary(
        new DictionaryPage(BytesInput.from(new byte[] {0b0101_0101}), 8, Encoding.PLAIN));
    assertThat(boolDict.getMaxId()).isEqualTo(7);
    assertThat(boolDict.decodeToBoolean(0)).isTrue();
    assertThat(boolDict.decodeToBoolean(1)).isFalse();
  }

  private static ColumnDescriptor descriptor(PrimitiveTypeName typeName, int typeLength) {
    PrimitiveType type = new PrimitiveType(Type.Repetition.REQUIRED, typeName, typeLength, "col");
    return new ColumnDescriptor(new String[] {"col"}, type, 0, 0);
  }
}
