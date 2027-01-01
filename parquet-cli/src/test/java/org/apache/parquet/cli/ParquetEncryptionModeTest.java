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
package org.apache.parquet.cli;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.HexFormat;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.ToolRunner;
import org.apache.parquet.cli.commands.FileTest;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.FileMetaData.EncryptionType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.event.LoggingEvent;

class ParquetEncryptionModeTest extends FileTest {
  @ParameterizedTest
  @EnumSource(EncryptionType.class)
  void reportsOnlyTheFileEncryptionMode(EncryptionType mode) throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(mode, conf);
    withLogger((console, events) -> {
      int result =
          ToolRunner.run(conf, new Main(console), new String[] {"meta", "--encryption", file.toString()});
      assertThat(result).isZero();
      assertThat(events).extracting(LoggingEvent::getMessage).containsExactly("File encryption: " + mode);
    });
  }

  @ParameterizedTest
  @EnumSource(
      value = EncryptionType.class,
      names = {"ENCRYPTED_FOOTER", "PLAINTEXT_FOOTER"})
  void requiresTheFooterKeyWhenTheFooterOrAColumnUsesIt(EncryptionType mode) throws Exception {
    Path file = writeFile(mode, new Configuration());

    CliTestBase.CliResult result = CliTestBase.cli("meta", "--encryption", file.toString());

    assertThat(result.exitCode()).isOne();
    assertThat(result.output()).contains("No keys available").doesNotContain("File encryption:");
  }

  @Test
  void regularMetaStillPrintsTheSchema() throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(EncryptionType.UNENCRYPTED, conf);
    withLogger((console, events) -> {
      int result = ToolRunner.run(conf, new Main(console), new String[] {"meta", file.toString()});
      assertThat(result).isZero();
      assertThat(events).extracting(LoggingEvent::getMessage).contains("Schema:\n{}");
    });
  }

  private Path writeFile(EncryptionType mode, Configuration conf) throws IOException {
    Path file = new Path(getTempFolder().toURI().resolve("sample.parquet"));
    MessageType schema = Types.buildMessage().required(INT32).named("value").named("sample");
    ExampleParquetWriter.Builder builder =
        ExampleParquetWriter.builder(file).withType(schema);
    if (mode != EncryptionType.UNENCRYPTED) {
      byte[] footerKey = new byte[16];
      new SecureRandom().nextBytes(footerKey);
      FileEncryptionProperties.Builder encryption = FileEncryptionProperties.builder(footerKey);
      if (mode == EncryptionType.PLAINTEXT_FOOTER) {
        encryption.withPlaintextFooter();
      }
      builder.withEncryption(encryption.build());
      conf.set("parquet.encryption.footer.key", HexFormat.of().formatHex(footerKey));
      conf.set("parquet.encryption.column.keys", "");
    }

    try (ParquetWriter<Group> writer = builder.build()) {
      writer.write(new SimpleGroupFactory(schema).newGroup().append("value", 42));
    }
    return file;
  }
}
