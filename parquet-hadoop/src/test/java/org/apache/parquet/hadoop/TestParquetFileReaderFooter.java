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
package org.apache.parquet.hadoop;

import static org.apache.parquet.hadoop.ParquetFileWriter.MAGIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.EncDecProperties;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class TestParquetFileReaderFooter {

  private static final MessageType SCHEMA =
      MessageTypeParser.parseMessageType("message test { required int32 value; }");

  @TempDir
  private Path tempDir;

  @Test
  void readPlaintextFooter() throws IOException {
    Path path = writeParquetFile("plaintext.parquet", null);

    ParquetMetadata footer = readFooter(path);

    assertThat(footer.getFileMetaData().getSchema()).isEqualTo(SCHEMA);
    assertThat(footer.getBlocks()).hasSize(1);
    assertThat(footer.getBlocks().get(0).getRowCount()).isEqualTo(1);
  }

  @Test
  void readEncryptedFooter() throws IOException {
    FileEncryptionProperties encryption =
        EncDecProperties.getFileEncryptionProperties(new String[] {"value"}, ParquetCipher.AES_GCM_V1, true);
    Path path = writeParquetFile("encrypted.parquet", encryption);
    ParquetReadOptions options = ParquetReadOptions.builder()
        .withDecryption(EncDecProperties.getFileDecryptionProperties())
        .build();

    ParquetMetadata footer = readFooter(path, options);

    assertThat(footer.getFileMetaData().getSchema()).isEqualTo(SCHEMA);
  }

  @Test
  void invalidTrailingMagicReportsOnlyMagicBytes() throws IOException {
    byte[] badMagic = "BAD!".getBytes(StandardCharsets.US_ASCII);
    Path path = writeSyntheticTailFile("bad-magic.parquet", 4, badMagic);

    assertThatThrownBy(() -> readFooter(path))
        .isInstanceOf(RuntimeException.class)
        .hasMessage(path + " is not a Parquet file. Expected magic number at tail, but found "
            + Arrays.toString(badMagic));
  }

  @Test
  void footerLengthExceedingIntMaxFailsFast() throws IOException {
    Path path = writeSyntheticTailFile("too-large-footer.parquet", 0x80000000, MAGIC);

    assertThatThrownBy(() -> readFooter(path))
        .isInstanceOf(RuntimeException.class)
        .hasMessage("footer is too large: 2147483648to be read");
  }

  @ParameterizedTest
  @CsvSource({"0, 8", "5, 3"})
  void corruptedFooterLengthOutOfBoundsFails(int footerLength, long expectedIndex) throws IOException {
    Path path = writeSyntheticTailFile("corrupted-length-" + footerLength + ".parquet", footerLength, MAGIC);

    assertThatThrownBy(() -> readFooter(path))
        .isInstanceOf(RuntimeException.class)
        .hasMessage("corrupted file: the footer index is not within the file: " + expectedIndex);
  }

  private ParquetMetadata readFooter(Path path) throws IOException {
    return readFooter(path, ParquetReadOptions.builder().build());
  }

  private ParquetMetadata readFooter(Path path, ParquetReadOptions options) throws IOException {
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(path), options)) {
      return reader.getFooter();
    }
  }

  private Path writeParquetFile(String name, FileEncryptionProperties encryptionProperties) throws IOException {
    Path path = tempDir.resolve(name);
    ExampleParquetWriter.Builder builder =
        ExampleParquetWriter.builder(new LocalOutputFile(path)).withType(SCHEMA);
    if (encryptionProperties != null) {
      builder.withEncryption(encryptionProperties);
    }
    try (ParquetWriter<Group> writer = builder.build()) {
      writer.write(new SimpleGroupFactory(SCHEMA).newGroup().append("value", 42));
    }
    return path;
  }

  private Path writeSyntheticTailFile(String name, int footerLength, byte[] trailingMagic) throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
    buf.put(MAGIC);
    buf.putInt(0);
    buf.putInt(footerLength);
    buf.put(trailingMagic);
    return Files.write(tempDir.resolve(name), buf.array());
  }
}
