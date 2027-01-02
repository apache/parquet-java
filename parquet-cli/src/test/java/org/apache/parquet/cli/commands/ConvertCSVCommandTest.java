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
package org.apache.parquet.cli.commands;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.cli.util.Schemas;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class ConvertCSVCommandTest extends CSVFileTest {
  @Test
  public void testConvertCSVCommand() throws IOException {
    File file = csvFile();
    ConvertCSVCommand command = new ConvertCSVCommand(createLogger());
    command.targets = Arrays.asList(file.getAbsolutePath());
    File output = new File(getTempFolder(), getClass().getSimpleName() + ".parquet");
    command.outputPath = output.getAbsolutePath();
    command.setConf(new Configuration());
    assertThat(command.run()).isZero();
    assertThat(output).exists();
  }

  @Test
  public void testConvertCSVCommandWithMultipleInput() throws IOException {
    File file = csvFile();
    ConvertCSVCommand command = new ConvertCSVCommand(createLogger());
    command.targets = Arrays.asList(file.getAbsolutePath(), file.getAbsolutePath());
    File output = new File(getTempFolder(), getClass().getSimpleName() + ".parquet");
    command.outputPath = output.getAbsolutePath();
    command.setConf(new Configuration());
    assertThat(command.run()).isZero();
    assertThat(output).exists();
  }

  @Test
  public void testConvertCSVCommandWithDifferentSchemas() {
    File file = csvFile();
    File fileWithDifferentSchema = csvFileWithDifferentSchema();
    ConvertCSVCommand command = new ConvertCSVCommand(createLogger());
    command.targets = Arrays.asList(file.getAbsolutePath(), fileWithDifferentSchema.getAbsolutePath());
    File output = new File(getTempFolder(), getClass().getSimpleName() + ".parquet");
    command.outputPath = output.getAbsolutePath();
    command.setConf(new Configuration());
    assertThatThrownBy(command::run)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("seems to have a different schema from others");
  }

  @Test
  public void testConvertCSVCommandWithGenericConf() throws IOException {
    File file = csvFile();
    ConvertCSVCommand command = new ConvertCSVCommand(createLogger());
    command.targets = Arrays.asList(file.getAbsolutePath());
    File output = new File(getTempFolder(), getClass().getSimpleName() + "_with_generic_conf.parquet");
    command.outputPath = output.getAbsolutePath();
    Configuration conf = new Configuration();
    conf.set("parquet.avro.write-parquet-uuid", "true");
    conf.set("parquet.avro.write-old-list-structure", "false");
    command.setConf(conf);
    assertThat(command.run()).isZero();
    assertThat(output).exists();
  }

  @ParameterizedTest
  @CsvSource({
    "0sample.csv, _0sample",
    ".sample.csv, _sample",
    ".0sample.csv, _0sample",
    ".csv, _csv",
    "..sample.csv, __sample",
    "-sample.csv, _sample",
    "my-sample.csv, my_sample",
    "2024-01-01.csv, _2024_01_01",
    "sample.v1.csv, sample",
    "échantillon.csv, _chantillon",
    "café.csv, caf_",
    "数据.csv, __"
  })
  public void testConvertCSVCommandDerivesRecordNameFromFilename(String inputFileName, String expectedRecordName)
      throws IOException {
    Path workDir = getTempFolder().toPath();
    Path input = Files.copy(csvFile().toPath(), workDir.resolve(inputFileName));
    Path output = workDir.resolve("output.parquet");

    Configuration conf = new Configuration();
    ConvertCSVCommand command = new ConvertCSVCommand(createLogger());
    command.targets = List.of(input.toString());
    command.outputPath = output.toString();
    command.setConf(conf);

    assertThat(command.run()).isZero();
    assertThat(output).exists();

    Schema avroSchema = Schemas.fromParquet(conf, output.toUri());
    assertThat(avroSchema.getName()).isEqualTo(expectedRecordName);
    try (ParquetFileReader reader =
        ParquetFileReader.open(HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(output.toUri()), conf))) {
      assertThat(reader.getFooter().getFileMetaData().getSchema().getName())
          .isEqualTo(expectedRecordName);
      assertThat(reader.getRecordCount()).isEqualTo(2L);
    }
  }
}
