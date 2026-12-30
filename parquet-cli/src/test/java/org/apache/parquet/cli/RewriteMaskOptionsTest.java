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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RewriteMaskOptionsTest extends CliTestBase {
  @Test
  void requiresModeWithMaskColumns() throws Exception {
    assertRejectedBeforeOverwrite("--mask-mode is required with --mask-columns", "--mask-columns", "binary_field");
  }

  @Test
  void requiresColumnsWithMaskMode() throws Exception {
    assertRejectedBeforeOverwrite("--mask-columns is required with --mask-mode", "--mask-mode", "nullify");
  }

  @Test
  void rejectsUnsupportedMaskMode() throws Exception {
    assertRejectedBeforeOverwrite(
        "Only nullify is supported for --mask-mode",
        "--mask-mode",
        "unknown",
        "--mask-columns",
        "binary_field");
  }

  @Test
  void rejectsEmptyMaskColumnList() throws Exception {
    assertRejectedBeforeOverwrite(
        "--mask-columns is required with --mask-mode", "--mask-mode", "nullify", "--mask-columns", ",");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  void rejectsBlankMaskColumnNames(String columns) throws Exception {
    assertRejectedBeforeOverwrite(
        "--mask-columns requires non-blank column names", "--mask-mode", "nullify", "--mask-columns", columns);
  }

  private void assertRejectedBeforeOverwrite(String expectedMessage, String... options) throws Exception {
    Path output = getTempFolder().toPath().resolve("existing.parquet");
    Files.writeString(output, "keep this file");
    List<String> args = new ArrayList<>(
        List.of("rewrite", "-i", parquetFile().getAbsolutePath(), "-o", output.toString(), "--overwrite"));
    args.addAll(List.of(options));

    CliResult result = cli(args.toArray(String[]::new));

    assertThat(result.exitCode()).isEqualTo(1);
    assertThat(result.output()).contains("Argument error", expectedMessage);
    assertThat(output).hasContent("keep this file");
  }
}
