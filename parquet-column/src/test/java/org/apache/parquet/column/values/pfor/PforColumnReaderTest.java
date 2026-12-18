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

import java.util.Collections;
import org.apache.parquet.Version;
import org.apache.parquet.VersionParser;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.impl.ColumnReaderImpl;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.mem.MemPageReader;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;

/**
 * Reads PFOR pages through the column reader. The reader is given the page's level count, which
 * includes nulls, so a page holding fewer values than its non-null rows passes the header check and
 * must fail when the column reader asks for a value the page does not have.
 */
public class PforColumnReaderTest {

  private static final int ROWS = 100;
  private static final int NON_NULL = 60;
  private static final int STORED = 50;

  private static final ColumnDescriptor COLUMN = MessageTypeParser.parseMessageType("message m { optional int32 a; }")
      .getColumns()
      .get(0);

  private static final ParquetProperties PROPS = ParquetProperties.builder()
      .withWriterVersion(WriterVersion.PARQUET_2_0)
      .withDictionaryEncoding(false)
      .withPforEncoding(true)
      .build();

  // Rows 0 and 1 of every 5 are null.
  private static boolean isNull(int row) {
    return row % 5 < 2;
  }

  private static BytesInput pforValues(int count) throws Exception {
    ValuesWriter writer = PROPS.newValuesWriter(COLUMN);
    for (int i = 0; i < count; i++) {
      writer.writeInteger(i * 3);
    }
    assertThat(writer.getEncoding()).isEqualTo(Encoding.PFOR);
    return BytesInput.copy(writer.getBytes());
  }

  private static DataPage v1Page() throws Exception {
    ValuesWriter levels = PROPS.newDefinitionLevelWriter(COLUMN);
    for (int row = 0; row < ROWS; row++) {
      levels.writeInteger(isNull(row) ? 0 : 1);
    }
    BytesInput bytes = BytesInput.concat(BytesInput.copy(levels.getBytes()), pforValues(STORED));
    return new DataPageV1(bytes, ROWS, (int) bytes.size(), null, Encoding.RLE, Encoding.RLE, Encoding.PFOR);
  }

  private static DataPage v2Page() throws Exception {
    RunLengthBitPackingHybridEncoder levels = PROPS.newDefinitionLevelEncoder(COLUMN);
    for (int row = 0; row < ROWS; row++) {
      levels.writeInt(isNull(row) ? 0 : 1);
    }
    return DataPageV2.uncompressed(
        ROWS,
        ROWS - NON_NULL,
        ROWS,
        BytesInput.empty(),
        BytesInput.copy(levels.toBytes()),
        Encoding.PFOR,
        pforValues(STORED),
        null);
  }

  // Reads the stored values back, then expects the next non-null row to fail.
  private static void assertFailsAfterTheStoredValues(DataPage page) throws Exception {
    MemPageReader pages =
        new MemPageReader(ROWS, Collections.singletonList(page).iterator(), null);
    ColumnReader reader = new ColumnReaderImpl(
        COLUMN, pages, new PrimitiveConverter() {}, VersionParser.parse(Version.FULL_VERSION));
    int read = 0;
    for (int row = 0; row < ROWS; row++) {
      assertThat(reader.getCurrentDefinitionLevel()).isEqualTo(isNull(row) ? 0 : 1);
      if (!isNull(row)) {
        if (read == STORED) {
          assertThatThrownBy(reader::getInteger).isInstanceOf(ParquetDecodingException.class);
          return;
        }
        assertThat(reader.getInteger()).isEqualTo(read * 3);
        read++;
      }
      reader.consume();
    }
    throw new AssertionError("read all " + ROWS + " rows from a page of " + STORED + " values");
  }

  @Test
  public void aV1PageWithFewerValuesThanNonNullRowsFails() throws Exception {
    assertFailsAfterTheStoredValues(v1Page());
  }

  @Test
  public void aV2PageWithFewerValuesThanNonNullRowsFails() throws Exception {
    assertFailsAfterTheStoredValues(v2Page());
  }
}
