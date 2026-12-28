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

import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.Reporter;
import org.apache.parquet.ErrorCollector;
import org.apache.parquet.crypto.ColumnDecryptionProperties;
import org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.parquet.crypto.DecryptionKeyRetrieverMock;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.crypto.ParquetCryptoRuntimeException;
import org.apache.parquet.crypto.SingleRow;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * This file contains samples for writing and reading encrypted Parquet files in different
 * encryption and decryption configurations. The samples have the following goals:
 * 1) Demonstrate usage of different options for data encryption and decryption.
 * 2) Produce encrypted files for interoperability tests with other (eg parquet-cpp)
 *    readers that support encryption.
 * 3) Produce encrypted files with plaintext footer, for testing the ability of legacy
 *    readers to parse the footer and read unencrypted columns.
 *
 * The write sample produces number of parquet files, each encrypted with a different
 * encryption configuration as described below.
 * The name of each file is in the form of:
 * tester<encryption config number>.parquet.encrypted.
 *
 * The read sample creates a set of decryption configurations and then uses each of them
 * to read all encrypted files in the input directory.
 *
 * The different encryption and decryption configurations are listed below.
 *
 *
 * A detailed description of the Parquet Modular Encryption specification can be found
 * here:
 * https://github.com/apache/parquet-format/blob/encryption/Encryption.md
 *
 * The write sample creates files with seven columns in the following
 * encryption configurations:
 *
 *  UNIFORM_ENCRYPTION:             Encrypt all columns and the footer with the same key.
 *                                  (uniform encryption)
 *  UNIFORM_ENCRYPTION_PLAINTEXT_FOOTER: Encrypt all columns with the same key.
 *                                  Do not encrypt footer.
 *  ENCRYPT_COLUMNS_AND_FOOTER:     Encrypt six columns and the footer, with different
 *                                  keys.
 *  ENCRYPT_COLUMNS_PLAINTEXT_FOOTER: Encrypt six columns, with different keys.
 *                                  Do not encrypt footer (to enable legacy readers)
 *                                  - plaintext footer mode.
 *  ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_COMPLETE: Encrypt six columns with different keys
 *                                  Do not encrypt footer. Encrypt the rest of the columns
 *                                  with the footer key.
 *  ENCRYPT_COLUMNS_AND_FOOTER_AAD: Encrypt six columns and the footer, with different
 *                                  keys. Supply aad_prefix for file identity
 *                                  verification.
 *  ENCRYPT_COLUMNS_AND_FOOTER_DISABLE_AAD_STORAGE:   Encrypt six columns and the footer,
 *                                  with different keys. Supply aad_prefix, and call
 *                                  disable_aad_prefix_storage to prevent file
 *                                  identity storage in file metadata.
 *  ENCRYPT_COLUMNS_AND_FOOTER_CTR: Encrypt six columns and the footer, with different
 *                                  keys. Use the alternative (AES_GCM_CTR_V1) algorithm.
 *  ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_CTR: Encrypt six columns with different keys and
 *                                  a plaintext footer, using AES_GCM_CTR_V1.
 *  NO_ENCRYPTION:                  Do not encrypt anything
 *
 *
 * The read sample uses each of the following decryption configurations to read every
 * encrypted files in the input directory:
 *
 *  DECRYPT_WITH_KEY_RETRIEVER:     Decrypt using key retriever that holds the keys of
 *                                  the encrypted columns and the footer key.
 *  DECRYPT_WITH_KEY_RETRIEVER_AAD: Decrypt using key retriever that holds the keys of
 *                                  the encrypted columns and the footer key. Supplies
 *                                  aad_prefix to verify file identity.
 *  DECRYPT_WITH_EXPLICIT_KEYS:     Decrypt using explicit column and footer keys
 *                                  (instead of key retrieval callback).
 *  NO_DECRYPTION:                  Do not decrypt anything.
 */
public class TestEncryptionOptions {
  private static final Logger LOG = LoggerFactory.getLogger(TestEncryptionOptions.class);

  @TempDir
  private java.nio.file.Path tempDir;

  private ErrorCollector errorCollector = new ErrorCollector();
  private InterOpTester interop = new InterOpTester();
  private static final String CHANGESET = "40379b3";
  private static final String PLAINTEXT_FOOTER_CTR_CHANGESET = "eedfad3f086678d282a00d8ff3cf8932d5d29af5";

  private static final byte[] FOOTER_ENCRYPTION_KEY = "0123456789012345".getBytes();
  private static final byte[][] COLUMN_ENCRYPTION_KEYS = {
    "1234567890123450".getBytes(),
    "1234567890123451".getBytes(),
    "1234567890123452".getBytes(),
    "1234567890123453".getBytes(),
    "1234567890123454".getBytes(),
    "1234567890123455".getBytes()
  };
  private static final String[] COLUMN_ENCRYPTION_KEY_IDS = {"kc1", "kc2", "kc3", "kc4", "kc5", "kc6"};
  private static final String FOOTER_ENCRYPTION_KEY_ID = "kf";
  private static final String AAD_PREFIX_STRING = "tester";

  private static final byte[] footerKeyMetadata = FOOTER_ENCRYPTION_KEY_ID.getBytes(StandardCharsets.UTF_8);
  private static final byte[] AADPrefix = AAD_PREFIX_STRING.getBytes(StandardCharsets.UTF_8);

  private static final int ROW_COUNT = 10000;
  private static final List<SingleRow> DATA = Collections.unmodifiableList(SingleRow.generateRandomData(ROW_COUNT));
  // The C++-generated interoperability fixtures contain one row group of 50 rows.
  private static final List<SingleRow> LINEAR_DATA = Collections.unmodifiableList(SingleRow.generateLinearData(50));

  private static final MessageType SCHEMA = SingleRow.getSchema();

  private static final DecryptionKeyRetrieverMock decryptionKeyRetrieverMock = new DecryptionKeyRetrieverMock()
      .putKey(FOOTER_ENCRYPTION_KEY_ID, FOOTER_ENCRYPTION_KEY)
      .putKey(COLUMN_ENCRYPTION_KEY_IDS[0], COLUMN_ENCRYPTION_KEYS[0])
      .putKey(COLUMN_ENCRYPTION_KEY_IDS[1], COLUMN_ENCRYPTION_KEYS[1])
      .putKey(COLUMN_ENCRYPTION_KEY_IDS[2], COLUMN_ENCRYPTION_KEYS[2])
      .putKey(COLUMN_ENCRYPTION_KEY_IDS[3], COLUMN_ENCRYPTION_KEYS[3])
      .putKey(COLUMN_ENCRYPTION_KEY_IDS[4], COLUMN_ENCRYPTION_KEYS[4])
      .putKey(COLUMN_ENCRYPTION_KEY_IDS[5], COLUMN_ENCRYPTION_KEYS[5]);

  public enum EncryptionConfiguration {
    UNIFORM_ENCRYPTION {
      /**
       * Encryption configuration 1: Encrypt all columns and the footer with the same key.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .build();
      }
    },
    ENCRYPT_COLUMNS_AND_FOOTER {
      /**
       * Encryption configuration 2: Encrypt six columns and the footer, with different keys.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = getColumnEncryptionPropertiesMap();
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(columnPropertiesMap)
            .build();
      }
    },
    ENCRYPT_COLUMNS_PLAINTEXT_FOOTER {
      /**
       * Encryption configuration 3: Encrypt six columns, with different keys.
       * Don't encrypt footer.
       * (plaintext footer mode, readable by legacy readers)
       */
      public FileEncryptionProperties getEncryptionProperties() {
        Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = getColumnEncryptionPropertiesMap();
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(columnPropertiesMap)
            .withPlaintextFooter()
            .build();
      }
    },
    ENCRYPT_COLUMNS_AND_FOOTER_AAD {
      /**
       * Encryption configuration 4: Encrypt six columns and the footer, with different keys.
       * Use aad_prefix.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = getColumnEncryptionPropertiesMap();
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(columnPropertiesMap)
            .withAADPrefix(AADPrefix)
            .build();
      }
    },
    ENCRYPT_COLUMNS_AND_FOOTER_DISABLE_AAD_STORAGE {
      /**
       * Encryption configuration 5: Encrypt six columns and the footer, with different keys.
       * Use aad_prefix and disable_aad_prefix_storage.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = getColumnEncryptionPropertiesMap();
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(columnPropertiesMap)
            .withAADPrefix(AADPrefix)
            .withoutAADPrefixStorage()
            .build();
      }
    },
    ENCRYPT_COLUMNS_AND_FOOTER_CTR {
      /**
       *  Encryption configuration 6: Encrypt six columns and the footer, with different keys.
       *  Use AES_GCM_CTR_V1 algorithm.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = getColumnEncryptionPropertiesMap();
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(columnPropertiesMap)
            .withAlgorithm(ParquetCipher.AES_GCM_CTR_V1)
            .build();
      }
    },
    ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_CTR {
      /**
       * Encryption configuration 9: Encrypt six columns with different keys and a plaintext footer.
       * Use AES_GCM_CTR_V1.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(getColumnEncryptionPropertiesMap())
            .withAlgorithm(ParquetCipher.AES_GCM_CTR_V1)
            .withPlaintextFooter()
            .build();
      }
    },
    UNIFORM_ENCRYPTION_PLAINTEXT_FOOTER {
      /**
       * Encryption configuration 7: Encrypt all columns with the same key.
       * Don't encrypt footer.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withPlaintextFooter()
            .withFooterKeyMetadata(footerKeyMetadata)
            .build();
      }
    },
    ENCRYPT_COLUMNS_PLAIN_FOOTER_COMPLETE {
      /**
       * Encryption configuration 8: Encrypt six columns with different keys.
       * Encrypt the rest of the columns with the footer key. Don't encrypt footer.
       */
      public FileEncryptionProperties getEncryptionProperties() {
        Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = getColumnEncryptionPropertiesMap();
        return FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
            .withFooterKeyMetadata(footerKeyMetadata)
            .withEncryptedColumns(columnPropertiesMap)
            .withCompleteColumnEncryption()
            .withPlaintextFooter()
            .build();
      }
    },
    NO_ENCRYPTION {
      public FileEncryptionProperties getEncryptionProperties() {
        return null;
      }
    };

    public abstract FileEncryptionProperties getEncryptionProperties();
  }

  public enum DecryptionConfiguration {
    DECRYPT_WITH_KEY_RETRIEVER {
      /**
       * Decryption configuration 1: Decrypt using key retriever callback that holds the keys
       * of the encrypted columns and the footer key.
       */
      public FileDecryptionProperties getDecryptionProperties() {
        return FileDecryptionProperties.builder()
            .withKeyRetriever(decryptionKeyRetrieverMock)
            .build();
      }
    },
    DECRYPT_WITH_KEY_RETRIEVER_AAD {
      /**
       * Decryption configuration 2: Decrypt using key retriever callback that holds the keys
       * of the encrypted columns and the footer key. Supply aad_prefix.
       */
      public FileDecryptionProperties getDecryptionProperties() {
        return FileDecryptionProperties.builder()
            .withKeyRetriever(decryptionKeyRetrieverMock)
            .withAADPrefix(AADPrefix)
            .build();
      }
    },
    DECRYPT_WITH_EXPLICIT_KEYS {
      /**
       * Decryption configuration 3: Decrypt using explicit column and footer keys.
       */
      public FileDecryptionProperties getDecryptionProperties() {
        Map<ColumnPath, ColumnDecryptionProperties> columnMap = getColumnDecryptionPropertiesMap();

        return FileDecryptionProperties.builder()
            .withColumnKeys(columnMap)
            .withFooterKey(FOOTER_ENCRYPTION_KEY)
            .build();
      }
    },
    NO_DECRYPTION {
      public FileDecryptionProperties getDecryptionProperties() {
        return null;
      }
    };

    public abstract FileDecryptionProperties getDecryptionProperties();
  }

  @AfterEach
  public void verifyNoCollectedErrors() {
    errorCollector.assertEmpty();
  }

  @Test
  public void testProjectPlaintextFieldWithEncryptedSibling() throws IOException, InterruptedException {
    java.nio.file.Path output = tempDir.resolve("nested.parquet");
    Path file = new Path(output.toUri());
    MessageType schema = MessageTypeParser.parseMessageType(
        "message data { required group item { required int32 id; required int32 score; } }");
    ColumnEncryptionProperties id = ColumnEncryptionProperties.builder(ColumnPath.get("item", "id"))
        .withKey(COLUMN_ENCRYPTION_KEYS[0])
        .build();
    FileEncryptionProperties encryption = FileEncryptionProperties.builder(FOOTER_ENCRYPTION_KEY)
        .withPlaintextFooter()
        .withEncryptedColumns(Collections.singletonMap(id.getPath(), id))
        .build();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withType(schema)
        .withEncryption(encryption)
        .build()) {
      Group row = new SimpleGroupFactory(schema).newGroup();
      row.addGroup("item").append("id", 7).append("score", 42);
      writer.write(row);
    }

    // PARQUET-2297: split initialization must not inspect the encrypted sibling's encodings.
    Configuration conf = new Configuration();
    conf.setBoolean(ParquetInputFormat.SPLIT_FILES, true);
    conf.set(ReadSupport.PARQUET_READ_SCHEMA, "message data { required group item { required int32 score; } }");
    FileSplit split = new FileSplit(file, 0, Files.size(output), new String[0]);
    try (ParquetRecordReader<Group> reader = new ParquetRecordReader<>(new GroupReadSupport())) {
      reader.initialize(split, conf, Reporter.NULL);
      assertThat(reader.nextKeyValue()).isTrue();
      assertThat(reader.getCurrentValue().getGroup("item", 0).getInteger("score", 0))
          .isEqualTo(42);
      assertThat(reader.nextKeyValue()).isFalse();
    }

    conf.unset(ReadSupport.PARQUET_READ_SCHEMA);
    try (ParquetRecordReader<Group> reader = new ParquetRecordReader<>(new GroupReadSupport())) {
      reader.initialize(split, conf, Reporter.NULL);
      assertThatThrownBy(reader::nextKeyValue)
          .isInstanceOf(ParquetDecodingException.class)
          .hasMessageContaining("nested.parquet")
          .hasCauseInstanceOf(ParquetCryptoRuntimeException.class);
    }
  }

  @Test
  public void testWriteReadEncryptedParquetFiles() throws IOException {
    Path rootPath = new Path(tempDir.toUri());
    LOG.info("======== testWriteReadEncryptedParquetFiles {} ========", rootPath.toString());
    byte[] AADPrefix = AAD_PREFIX_STRING.getBytes(StandardCharsets.UTF_8);
    // Write using various encryption configurations
    testWriteEncryptedParquetFiles(rootPath, DATA);
    // Read using various decryption configurations.
    testReadEncryptedParquetFiles(rootPath, DATA);
  }

  /**
   * This interop test should be run from a separate integration tests suite, so it's not marked with @Test.
   * It's not moved into a separate file since it shares many utilities with the unit tests in this file.
   *
   * @param errorCollector - the error collector of the integration tests suite
   * @throws IOException
   */
  public void testInteropReadEncryptedParquetFiles(ErrorCollector errorCollector) throws IOException {
    this.errorCollector = errorCollector;
    boolean readOnlyEncrypted = true;
    byte[] AADPrefix = AAD_PREFIX_STRING.getBytes(StandardCharsets.UTF_8);
    // Read using various decryption configurations.
    testInteropReadEncryptedParquetFiles(readOnlyEncrypted, LINEAR_DATA);
  }

  private void testWriteEncryptedParquetFiles(Path root, List<SingleRow> data) throws IOException {
    Configuration conf = new Configuration();

    int pageSize = data.size() / 10; // Ensure that several pages will be created
    int rowGroupSize = pageSize * 6 * 5; // Ensure that there are more row-groups created

    SimpleGroupFactory f = new SimpleGroupFactory(SCHEMA);

    EncryptionConfiguration[] encryptionConfigurations = EncryptionConfiguration.values();
    for (EncryptionConfiguration encryptionConfiguration : encryptionConfigurations) {
      Path file = new Path(root, getFileName(encryptionConfiguration));
      FileEncryptionProperties encryptionProperties = encryptionConfiguration.getEncryptionProperties();
      LOG.info("\nWrite " + file.toString());
      try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
          .withWriteMode(OVERWRITE)
          .withRowGroupSize(rowGroupSize)
          .withPageSize(pageSize)
          .withType(SCHEMA)
          .withConf(conf)
          .withEncryption(encryptionProperties)
          .build()) {

        for (SingleRow singleRow : data) {
          writer.write(f.newGroup()
              .append(SingleRow.BOOLEAN_FIELD_NAME, singleRow.boolean_field)
              .append(SingleRow.INT32_FIELD_NAME, singleRow.int32_field)
              .append(SingleRow.FLOAT_FIELD_NAME, singleRow.float_field)
              .append(SingleRow.DOUBLE_FIELD_NAME, singleRow.double_field)
              .append(SingleRow.BINARY_FIELD_NAME, Binary.fromConstantByteArray(singleRow.ba_field))
              .append(
                  SingleRow.FIXED_LENGTH_BINARY_FIELD_NAME,
                  Binary.fromConstantByteArray(singleRow.flba_field))
              .append(SingleRow.PLAINTEXT_INT32_FIELD_NAME, singleRow.plaintext_int32_field));
        }
      }
    }
  }

  private String getFileName(EncryptionConfiguration encryptionConfiguration) {
    return encryptionConfiguration.toString().toLowerCase() + ".parquet.encrypted";
  }

  private void testReadEncryptedParquetFiles(Path root, List<SingleRow> data) {
    Configuration conf = new Configuration();
    DecryptionConfiguration[] decryptionConfigurations = DecryptionConfiguration.values();
    for (DecryptionConfiguration decryptionConfiguration : decryptionConfigurations) {
      EncryptionConfiguration[] encryptionConfigurations = EncryptionConfiguration.values();
      for (EncryptionConfiguration encryptionConfiguration : encryptionConfigurations) {
        Path file = new Path(root, getFileName(encryptionConfiguration));
        LOG.info("==> Decryption configuration {}", decryptionConfiguration);
        FileDecryptionProperties fileDecryptionProperties = decryptionConfiguration.getDecryptionProperties();

        LOG.info("--> Read file {} {}", file.toString(), encryptionConfiguration);

        // Read only the non-encrypted columns
        if ((decryptionConfiguration == DecryptionConfiguration.NO_DECRYPTION)
            && (encryptionConfiguration == EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER
                || encryptionConfiguration
                    == EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_CTR)) {
          conf.set(
              "parquet.read.schema",
              Types.buildMessage()
                  .optional(INT32)
                  .named(SingleRow.PLAINTEXT_INT32_FIELD_NAME)
                  .named("FormatTestObject")
                  .toString());
        }

        // Project column encrypted with footer key
        if ((decryptionConfiguration == DecryptionConfiguration.NO_DECRYPTION)
            && (encryptionConfiguration == EncryptionConfiguration.ENCRYPT_COLUMNS_PLAIN_FOOTER_COMPLETE)) {
          conf.set(
              "parquet.read.schema",
              Types.buildMessage()
                  .optional(INT32)
                  .named(SingleRow.PLAINTEXT_INT32_FIELD_NAME)
                  .named("FormatTestObject")
                  .toString());
        }

        int rowNum = 0;
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
            .withConf(conf)
            .withDecryption(fileDecryptionProperties)
            .build()) {
          for (Group group = reader.read(); group != null; group = reader.read()) {
            SingleRow rowExpected = data.get(rowNum++);
            // plaintext columns
            if (rowExpected.plaintext_int32_field
                != group.getInteger(SingleRow.PLAINTEXT_INT32_FIELD_NAME, 0)) {
              addErrorToErrorCollectorAndLog(
                  "Wrong int", encryptionConfiguration, decryptionConfiguration);
            }
            // encrypted columns
            if (decryptionConfiguration != DecryptionConfiguration.NO_DECRYPTION) {
              if (rowExpected.boolean_field != group.getBoolean(SingleRow.BOOLEAN_FIELD_NAME, 0)) {
                addErrorToErrorCollectorAndLog(
                    "Wrong bool", encryptionConfiguration, decryptionConfiguration);
              }
              if (rowExpected.int32_field != group.getInteger(SingleRow.INT32_FIELD_NAME, 0)) {
                addErrorToErrorCollectorAndLog(
                    "Wrong int", encryptionConfiguration, decryptionConfiguration);
              }
              if (rowExpected.float_field != group.getFloat(SingleRow.FLOAT_FIELD_NAME, 0)) {
                addErrorToErrorCollectorAndLog(
                    "Wrong float", encryptionConfiguration, decryptionConfiguration);
              }
              if (rowExpected.double_field != group.getDouble(SingleRow.DOUBLE_FIELD_NAME, 0)) {
                addErrorToErrorCollectorAndLog(
                    "Wrong double", encryptionConfiguration, decryptionConfiguration);
              }
              if ((null != rowExpected.ba_field)
                  && !Arrays.equals(
                      rowExpected.ba_field,
                      group.getBinary(SingleRow.BINARY_FIELD_NAME, 0)
                          .getBytes())) {
                addErrorToErrorCollectorAndLog(
                    "Wrong byte array", encryptionConfiguration, decryptionConfiguration);
              }
              if (!Arrays.equals(
                  rowExpected.flba_field,
                  group.getBinary(SingleRow.FIXED_LENGTH_BINARY_FIELD_NAME, 0)
                      .getBytes())) {
                addErrorToErrorCollectorAndLog(
                    "Wrong fixed-length byte array",
                    encryptionConfiguration,
                    decryptionConfiguration);
              }
            }
          }
          assertThat(rowNum).isEqualTo(data.size());
        } catch (ParquetCryptoRuntimeException e) {
          checkResult(file.getName(), decryptionConfiguration, e);
        } catch (Exception e) {
          e.printStackTrace();
          addErrorToErrorCollectorAndLog(
              "Unexpected exception: " + e.getClass().getName() + " with message: " + e.getMessage(),
              encryptionConfiguration,
              decryptionConfiguration);
        }
        conf.unset("parquet.read.schema");
      }
    }
  }

  private void testInteropReadEncryptedParquetFiles(boolean readOnlyEncrypted, List<SingleRow> data)
      throws IOException {
    Configuration conf = new Configuration();
    DecryptionConfiguration[] decryptionConfigurations = DecryptionConfiguration.values();
    for (DecryptionConfiguration decryptionConfiguration : decryptionConfigurations) {
      EncryptionConfiguration[] encryptionConfigurations = EncryptionConfiguration.values();
      for (EncryptionConfiguration encryptionConfiguration : encryptionConfigurations) {
        if (readOnlyEncrypted && (EncryptionConfiguration.NO_ENCRYPTION == encryptionConfiguration)) {
          continue;
        }
        if (EncryptionConfiguration.UNIFORM_ENCRYPTION_PLAINTEXT_FOOTER == encryptionConfiguration) {
          continue;
        }
        if (EncryptionConfiguration.ENCRYPT_COLUMNS_PLAIN_FOOTER_COMPLETE == encryptionConfiguration) {
          continue;
        }
        boolean plaintextFooterCtr =
            encryptionConfiguration == EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_CTR;
        String changeset = plaintextFooterCtr ? PLAINTEXT_FOOTER_CTR_CHANGESET : CHANGESET;
        Path file = interop.GetInterOpFile(getFileName(encryptionConfiguration), changeset);
        LOG.info("==> Decryption configuration {}", decryptionConfiguration);
        FileDecryptionProperties fileDecryptionProperties = decryptionConfiguration.getDecryptionProperties();

        LOG.info("--> Read file {} {}", file.toString(), encryptionConfiguration);

        // Read only the non-encrypted columns
        if ((decryptionConfiguration == DecryptionConfiguration.NO_DECRYPTION)
            && (encryptionConfiguration == EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER
                || encryptionConfiguration
                    == EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_CTR)) {
          conf.set(
              "parquet.read.schema",
              Types.buildMessage()
                  .required(BOOLEAN)
                  .named(SingleRow.BOOLEAN_FIELD_NAME)
                  .required(INT32)
                  .named(SingleRow.INT32_FIELD_NAME)
                  .named("FormatTestObject")
                  .toString());
        }

        int rowNum = 0;
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
            .withConf(conf)
            .withDecryption(fileDecryptionProperties)
            .build()) {
          for (Group group = reader.read(); group != null; group = reader.read()) {
            SingleRow rowExpected = data.get(rowNum++);
            // plaintext columns
            if (rowExpected.boolean_field != group.getBoolean(SingleRow.BOOLEAN_FIELD_NAME, 0)) {
              addErrorToErrorCollectorAndLog(
                  "Wrong bool", encryptionConfiguration, decryptionConfiguration);
            }
            if (rowExpected.int32_field != group.getInteger(SingleRow.INT32_FIELD_NAME, 0)) {
              addErrorToErrorCollectorAndLog(
                  "Wrong int", encryptionConfiguration, decryptionConfiguration);
            }
            // encrypted columns
            if (decryptionConfiguration != DecryptionConfiguration.NO_DECRYPTION) {
              if (rowExpected.float_field != group.getFloat(SingleRow.FLOAT_FIELD_NAME, 0)) {
                addErrorToErrorCollectorAndLog(
                    "Wrong float", encryptionConfiguration, decryptionConfiguration);
              }
              if (rowExpected.double_field != group.getDouble(SingleRow.DOUBLE_FIELD_NAME, 0)) {
                addErrorToErrorCollectorAndLog(
                    "Wrong double", encryptionConfiguration, decryptionConfiguration);
              }
            }
          }
          assertThat(rowNum).isEqualTo(data.size());
        } catch (ParquetCryptoRuntimeException e) {
          checkResult(file.getName(), decryptionConfiguration, e);
        } catch (Exception e) {
          e.printStackTrace();
          addErrorToErrorCollectorAndLog(
              "Unexpected exception: " + e.getClass().getName() + " with message: " + e.getMessage(),
              encryptionConfiguration,
              decryptionConfiguration);
        }
        conf.unset("parquet.read.schema");
      }
    }
  }

  /**
   * Check that the decryption result is as expected.
   */
  private void checkResult(
      String file, DecryptionConfiguration decryptionConfiguration, ParquetCryptoRuntimeException exception) {
    String errorMessage = exception.getMessage();
    String exceptionMsg = (null == errorMessage ? exception.toString() : errorMessage);
    // Extract encryptionConfigurationNumber from the parquet file name.
    EncryptionConfiguration encryptionConfiguration = getEncryptionConfigurationFromFilename(file);

    // Encryption_configuration 5 contains aad_prefix and
    // disable_aad_prefix_storage.
    // An exception is expected to be thrown if the file is not decrypted with aad_prefix.
    if (encryptionConfiguration == EncryptionConfiguration.ENCRYPT_COLUMNS_AND_FOOTER_DISABLE_AAD_STORAGE) {
      if (decryptionConfiguration == DecryptionConfiguration.DECRYPT_WITH_KEY_RETRIEVER
          || decryptionConfiguration == DecryptionConfiguration.DECRYPT_WITH_EXPLICIT_KEYS) {
        if (!exceptionMsg.contains("AAD")) {
          addErrorToErrorCollectorAndLog(
              "Expecting AAD related exception",
              exceptionMsg,
              encryptionConfiguration,
              decryptionConfiguration);
        } else {
          LOG.info("Exception as expected: " + exceptionMsg);
        }
        return;
      }
    }
    // Decryption configuration 2 contains aad_prefix. An exception is expected to
    // be thrown if the file was not encrypted with the same aad_prefix.
    if (decryptionConfiguration == DecryptionConfiguration.DECRYPT_WITH_KEY_RETRIEVER_AAD) {
      if (encryptionConfiguration != EncryptionConfiguration.ENCRYPT_COLUMNS_AND_FOOTER_DISABLE_AAD_STORAGE
          && encryptionConfiguration != EncryptionConfiguration.ENCRYPT_COLUMNS_AND_FOOTER_AAD
          && encryptionConfiguration != EncryptionConfiguration.NO_ENCRYPTION) {
        if (!exceptionMsg.contains("AAD")) {
          addErrorToErrorCollectorAndLog(
              "Expecting AAD related exception",
              exceptionMsg,
              encryptionConfiguration,
              decryptionConfiguration);
        } else {
          LOG.info("Exception as expected: " + exceptionMsg);
        }
        return;
      }
    }
    // Last encryption_configuration has null encryptor, so parquet is plaintext.
    // An exception is expected to be thrown if the file is being decrypted.
    if (encryptionConfiguration == EncryptionConfiguration.NO_ENCRYPTION) {
      if ((decryptionConfiguration == DecryptionConfiguration.DECRYPT_WITH_KEY_RETRIEVER)
          || (decryptionConfiguration == DecryptionConfiguration.DECRYPT_WITH_KEY_RETRIEVER_AAD)
          || (decryptionConfiguration == DecryptionConfiguration.DECRYPT_WITH_EXPLICIT_KEYS)) {
        if (!exceptionMsg.endsWith("Applying decryptor on plaintext file")) {
          addErrorToErrorCollectorAndLog(
              "Expecting exception Applying decryptor on plaintext file",
              exceptionMsg,
              encryptionConfiguration,
              decryptionConfiguration);
        } else {
          LOG.info("Exception as expected: " + exceptionMsg);
        }
        return;
      }
    }
    // Decryption configuration 4 is null, so only plaintext file can be read. An exception is expected to
    // be thrown if the file is encrypted.
    if (decryptionConfiguration == DecryptionConfiguration.NO_DECRYPTION) {
      if ((encryptionConfiguration != EncryptionConfiguration.NO_ENCRYPTION
          && encryptionConfiguration != EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER
          && encryptionConfiguration != EncryptionConfiguration.ENCRYPT_COLUMNS_PLAINTEXT_FOOTER_CTR)) {
        if (!exceptionMsg.endsWith("No keys available")
            && !exceptionMsg.endsWith("Null File Decryptor")
            && !exceptionMsg.endsWith("Footer key unavailable")) {
          addErrorToErrorCollectorAndLog(
              "Expecting No keys available exception",
              exceptionMsg,
              encryptionConfiguration,
              decryptionConfiguration);
        } else {
          LOG.info("Exception as expected: " + exceptionMsg);
        }
        return;
      }
    }
    exception.printStackTrace();
    addErrorToErrorCollectorAndLog(
        "Didn't expect an exception", exceptionMsg, encryptionConfiguration, decryptionConfiguration);
  }

  private EncryptionConfiguration getEncryptionConfigurationFromFilename(String file) {
    if (!file.endsWith(".parquet.encrypted")) {
      return null;
    }
    String fileNamePrefix = file.replaceFirst(".parquet.encrypted", "");
    try {
      EncryptionConfiguration encryptionConfiguration =
          EncryptionConfiguration.valueOf(fileNamePrefix.toUpperCase());
      return encryptionConfiguration;
    } catch (IllegalArgumentException e) {
      LOG.error("File name doesn't match any known encryption configuration: " + file);
      errorCollector.addError(e);
      return null;
    }
  }

  private void addErrorToErrorCollectorAndLog(
      String errorMessage,
      String exceptionMessage,
      EncryptionConfiguration encryptionConfiguration,
      DecryptionConfiguration decryptionConfiguration) {
    String fullErrorMessage = String.format(
        "%s - %s Error: %s, but got [%s]",
        encryptionConfiguration, decryptionConfiguration, errorMessage, exceptionMessage);

    errorCollector.addError(new Throwable(fullErrorMessage));
    LOG.error(fullErrorMessage);
  }

  private void addErrorToErrorCollectorAndLog(
      String errorMessage,
      EncryptionConfiguration encryptionConfiguration,
      DecryptionConfiguration decryptionConfiguration) {
    String fullErrorMessage =
        String.format("%s - %s Error: %s", encryptionConfiguration, decryptionConfiguration, errorMessage);

    errorCollector.addError(new Throwable(fullErrorMessage));
    LOG.error(fullErrorMessage);
  }

  private static Map<ColumnPath, ColumnEncryptionProperties> getColumnEncryptionPropertiesMap() {
    Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = new HashMap<>();

    ColumnEncryptionProperties columnPropertiesDouble = ColumnEncryptionProperties.builder(
            SingleRow.DOUBLE_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[0])
        .withKeyID(COLUMN_ENCRYPTION_KEY_IDS[0])
        .build();
    columnPropertiesMap.put(columnPropertiesDouble.getPath(), columnPropertiesDouble);

    ColumnEncryptionProperties columnPropertiesFloat = ColumnEncryptionProperties.builder(
            SingleRow.FLOAT_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[1])
        .withKeyID(COLUMN_ENCRYPTION_KEY_IDS[1])
        .build();
    columnPropertiesMap.put(columnPropertiesFloat.getPath(), columnPropertiesFloat);

    ColumnEncryptionProperties columnPropertiesBool = ColumnEncryptionProperties.builder(
            SingleRow.BOOLEAN_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[2])
        .withKeyID(COLUMN_ENCRYPTION_KEY_IDS[2])
        .build();
    columnPropertiesMap.put(columnPropertiesBool.getPath(), columnPropertiesBool);

    ColumnEncryptionProperties columnPropertiesInt32 = ColumnEncryptionProperties.builder(
            SingleRow.INT32_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[3])
        .withKeyID(COLUMN_ENCRYPTION_KEY_IDS[3])
        .build();
    columnPropertiesMap.put(columnPropertiesInt32.getPath(), columnPropertiesInt32);

    ColumnEncryptionProperties columnPropertiesBinary = ColumnEncryptionProperties.builder(
            SingleRow.BINARY_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[4])
        .withKeyID(COLUMN_ENCRYPTION_KEY_IDS[4])
        .build();
    columnPropertiesMap.put(columnPropertiesBinary.getPath(), columnPropertiesBinary);

    ColumnEncryptionProperties columnPropertiesFixed = ColumnEncryptionProperties.builder(
            SingleRow.FIXED_LENGTH_BINARY_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[5])
        .withKeyID(COLUMN_ENCRYPTION_KEY_IDS[5])
        .build();
    columnPropertiesMap.put(columnPropertiesFixed.getPath(), columnPropertiesFixed);

    return columnPropertiesMap;
  }

  private static Map<ColumnPath, ColumnDecryptionProperties> getColumnDecryptionPropertiesMap() {
    Map<ColumnPath, ColumnDecryptionProperties> columnMap = new HashMap<>();

    ColumnDecryptionProperties columnDecryptionPropsDouble = ColumnDecryptionProperties.builder(
            SingleRow.DOUBLE_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[0])
        .build();
    columnMap.put(columnDecryptionPropsDouble.getPath(), columnDecryptionPropsDouble);

    ColumnDecryptionProperties columnDecryptionPropsFloat = ColumnDecryptionProperties.builder(
            SingleRow.FLOAT_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[1])
        .build();
    columnMap.put(columnDecryptionPropsFloat.getPath(), columnDecryptionPropsFloat);

    ColumnDecryptionProperties columnDecryptionPropsBool = ColumnDecryptionProperties.builder(
            SingleRow.BOOLEAN_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[2])
        .build();
    columnMap.put(columnDecryptionPropsBool.getPath(), columnDecryptionPropsBool);

    ColumnDecryptionProperties columnDecryptionPropsInt32 = ColumnDecryptionProperties.builder(
            SingleRow.INT32_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[3])
        .build();
    columnMap.put(columnDecryptionPropsInt32.getPath(), columnDecryptionPropsInt32);

    ColumnDecryptionProperties columnDecryptionPropsBinary = ColumnDecryptionProperties.builder(
            SingleRow.BINARY_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[4])
        .build();
    columnMap.put(columnDecryptionPropsBinary.getPath(), columnDecryptionPropsBinary);

    ColumnDecryptionProperties columnDecryptionPropsFixed = ColumnDecryptionProperties.builder(
            SingleRow.FIXED_LENGTH_BINARY_FIELD_NAME)
        .withKey(COLUMN_ENCRYPTION_KEYS[5])
        .build();
    columnMap.put(columnDecryptionPropsFixed.getPath(), columnDecryptionPropsFixed);

    return columnMap;
  }
}
