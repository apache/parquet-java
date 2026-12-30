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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.parquet.Version;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class CliBehaviorTest extends CliTestBase {

  @Test
  void printsVersion() throws Exception {
    CliResult result = cli("version");

    assertThat(result.exitCode()).isZero();
    assertThat(result.output()).isEqualTo(Version.FULL_VERSION);
  }

  @Test
  void rejectsUnknownCommand() throws Exception {
    CliResult result = cli("not-a-command");

    assertThat(result.exitCode()).isNotZero();
    assertThat(result.output()).contains("not-a-command");
  }

  @Test
  void printsValidToAvroExamples() throws Exception {
    CliResult result = cli("help", "to-avro");

    assertThat(result.exitCode()).isZero();
    assertThat(result.output())
        .contains(
            "parquet to-avro sample.parquet -o sample.avro",
            "parquet to-avro path/to/sample.json -o hdfs:/user/me/sample.avro",
            "parquet to-avro s3:/data/path/sample.parquet -o sample.avro");
    assertExamplesParseable("to-avro");
  }

  @Test
  void printsMetaExamples() throws Exception {
    CliResult result = cli("help", "meta");

    assertThat(result.exitCode()).isZero();
    assertThat(result.output()).contains("Examples:", "parquet meta sample.parquet");
    assertExamplesParseable("meta");
  }

  @Test
  void omitsExamplesHeadingWhenCommandHasNoExamples() throws Exception {
    for (String command : List.of("version", "help")) {
      CliResult result = cli("help", command);

      assertThat(result.exitCode()).isZero();
      assertThat(result.output()).doesNotContain("Examples:");
    }
  }

  private static void assertExamplesParseable(String commandName) {
    Logger logger = LoggerFactory.getLogger(CliBehaviorTest.class);
    Command command = (Command)
        new Main(logger).jc.getCommands().get(commandName).getObjects().get(0);
    List<String> exampleInvocations = command.getExamples().stream()
        .filter(line -> !line.startsWith("#"))
        .toList();
    assertThat(exampleInvocations).isNotEmpty();
    for (String example : exampleInvocations) {
      List<String> args = new ArrayList<>();
      args.add(commandName);
      args.addAll(Arrays.asList(example.split("\\s+")));
      Main main = new Main(logger);
      assertThatCode(() -> main.jc.parse(args.toArray(String[]::new))).doesNotThrowAnyException();
    }
  }
}
