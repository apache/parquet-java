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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.EncDecProperties;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.SeekableInputStream;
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

  // GH-3074: footer length (4 bytes) and trailing magic (4 bytes) must be fetched in one
  // readFully(byte[8]) call with zero single-byte read() calls, instead of 4 x read() + 1 x readFully(byte[4]).
  @Test
  void readPlaintextFooterUsesSingleReadFullyCall() throws IOException {
    Path path = writeParquetFile("plaintext.parquet", null);
    InputFile inputFile = new LocalInputFile(path);
    ParquetReadOptions options = ParquetReadOptions.builder().build();

    try (CountingSeekableInputStream stream = new CountingSeekableInputStream(inputFile.newStream())) {
      ParquetMetadata footer = ParquetFileReader.readFooter(inputFile, options, stream);

      assertThat(footer.getFileMetaData().getSchema()).isEqualTo(SCHEMA);
      assertThat(footer.getBlocks()).hasSize(1);
      assertThat(footer.getBlocks().get(0).getRowCount()).isEqualTo(1);
      assertThat(stream.getSingleByteReadCount()).isZero();
      assertThat(stream.getReadFullyByteArrayLengths()).containsExactly(8);
      assertThat(stream.getReadFullyByteBufferLengths()).hasSize(1);
    }
  }

  // GH-3074: encrypted footer (trailing EFMAGIC "PARE") must also be parsed via a single
  // readFully(byte[8]) call and in-place magic comparison.
  @Test
  void readEncryptedFooterUsesSingleReadFullyCall() throws IOException {
    FileEncryptionProperties encryptionProperties =
        EncDecProperties.getFileEncryptionProperties(new String[] {"value"}, ParquetCipher.AES_GCM_V1, true);
    FileDecryptionProperties decryptionProperties = EncDecProperties.getFileDecryptionProperties();

    Path path = writeParquetFile("encrypted.parquet", encryptionProperties);
    InputFile inputFile = new LocalInputFile(path);
    ParquetReadOptions options = ParquetReadOptions.builder()
        .withDecryption(decryptionProperties)
        .build();

    try (CountingSeekableInputStream stream = new CountingSeekableInputStream(inputFile.newStream())) {
      ParquetMetadata footer = ParquetFileReader.readFooter(inputFile, options, stream);

      assertThat(footer.getFileMetaData().getSchema()).isEqualTo(SCHEMA);
      assertThat(footer.getBlocks()).hasSize(1);
      assertThat(footer.getBlocks().get(0).getRowCount()).isEqualTo(1);
      assertThat(stream.getSingleByteReadCount()).isZero();
      assertThat(stream.getReadFullyByteArrayLengths()).containsExactly(8);
      assertThat(stream.getReadFullyByteBufferLengths()).hasSize(1);
    }
  }

  // Verifies invalid trailing magic reports only the 4 magic bytes (not the preceding 4-byte length)
  // while still reading the 8-byte trailer in a single readFully(byte[8]) call.
  @Test
  void invalidTrailingMagicReportsOnlyMagicBytes() throws IOException {
    byte[] badMagic = "BAD!".getBytes(StandardCharsets.US_ASCII);
    Path path = writeSyntheticTailFile("bad-magic.parquet", 4, badMagic);
    InputFile inputFile = new LocalInputFile(path);
    ParquetReadOptions options = ParquetReadOptions.builder().build();

    try (CountingSeekableInputStream stream = new CountingSeekableInputStream(inputFile.newStream())) {
      assertThatThrownBy(() -> ParquetFileReader.readFooter(inputFile, options, stream))
          .isInstanceOf(RuntimeException.class)
          .hasMessage(path + " is not a Parquet file. Expected magic number at tail, but found "
              + Arrays.toString(badMagic));
      assertThat(stream.getSingleByteReadCount()).isZero();
      assertThat(stream.getReadFullyByteArrayLengths()).containsExactly(8);
    }
  }

  // PR 3136 + GH-3074: unsigned 32-bit footer length > Integer.MAX_VALUE (0x80000000 = 2147483648)
  // must still fail fast after reading the 8-byte trailer in one readFully(byte[8]) call.
  @Test
  void footerLengthExceedingIntMaxFailsFast() throws IOException {
    Path path = writeSyntheticTailFile("too-large-footer.parquet", 0x80000000, MAGIC);
    InputFile inputFile = new LocalInputFile(path);
    ParquetReadOptions options = ParquetReadOptions.builder().build();

    try (CountingSeekableInputStream stream = new CountingSeekableInputStream(inputFile.newStream())) {
      assertThatThrownBy(() -> ParquetFileReader.readFooter(inputFile, options, stream))
          .isInstanceOf(RuntimeException.class)
          .hasMessage("footer is too large: 2147483648to be read");
      assertThat(stream.getSingleByteReadCount()).isZero();
      assertThat(stream.getReadFullyByteArrayLengths()).containsExactly(8);
    }
  }

  // Verifies boundary checks on fileMetadataIndex (fileLen=16 => fileMetadataLengthIndex=8;
  // footerLength=0 yields index 8 >= 8, footerLength=5 yields index 3 < MAGIC.length).
  @ParameterizedTest
  @CsvSource({"0, 8", "5, 3"})
  void corruptedFooterLengthOutOfBoundsFails(int footerLength, long expectedIndex) throws IOException {
    Path path = writeSyntheticTailFile("corrupted-length-" + footerLength + ".parquet", footerLength, MAGIC);
    InputFile inputFile = new LocalInputFile(path);
    ParquetReadOptions options = ParquetReadOptions.builder().build();

    try (CountingSeekableInputStream stream = new CountingSeekableInputStream(inputFile.newStream())) {
      assertThatThrownBy(() -> ParquetFileReader.readFooter(inputFile, options, stream))
          .isInstanceOf(RuntimeException.class)
          .hasMessage("corrupted file: the footer index is not within the file: " + expectedIndex);
      assertThat(stream.getSingleByteReadCount()).isZero();
      assertThat(stream.getReadFullyByteArrayLengths()).containsExactly(8);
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

  private static final class CountingSeekableInputStream extends SeekableInputStream {
    private final SeekableInputStream delegate;
    private int singleByteReadCount;
    private final List<Integer> readFullyByteArrayLengths = new ArrayList<>();
    private final List<Integer> readFullyByteBufferLengths = new ArrayList<>();

    private CountingSeekableInputStream(SeekableInputStream delegate) {
      this.delegate = delegate;
    }

    int getSingleByteReadCount() {
      return singleByteReadCount;
    }

    List<Integer> getReadFullyByteArrayLengths() {
      return readFullyByteArrayLengths;
    }

    List<Integer> getReadFullyByteBufferLengths() {
      return readFullyByteBufferLengths;
    }

    @Override
    public int read() throws IOException {
      singleByteReadCount++;
      return delegate.read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      return delegate.read(b, off, len);
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      delegate.seek(newPos);
    }

    @Override
    public void readFully(byte[] bytes) throws IOException {
      readFullyByteArrayLengths.add(bytes.length);
      delegate.readFully(bytes);
    }

    @Override
    public void readFully(byte[] bytes, int start, int len) throws IOException {
      readFullyByteArrayLengths.add(len);
      delegate.readFully(bytes, start, len);
    }

    @Override
    public int read(ByteBuffer buf) throws IOException {
      return delegate.read(buf);
    }

    @Override
    public void readFully(ByteBuffer buf) throws IOException {
      readFullyByteBufferLengths.add(buf.remaining());
      delegate.readFully(buf);
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }
}
