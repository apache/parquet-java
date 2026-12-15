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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

@Isolated
class TestInterOpLocalFixtures {
  private static final String PROPERTY = "parquet.testing.localFixtureRoot";
  private static final String FILE_NAME = "reference.parquet";

  @TempDir
  private Path tempDir;

  private String previousFixtureRoot;

  @BeforeEach
  void configureLocalRoot() throws IOException {
    Path root = Files.createDirectory(tempDir.resolve("local corpus"));
    previousFixtureRoot = System.setProperty(PROPERTY, root.toString());
  }

  @AfterEach
  void restoreLocalRoot() {
    restoreProperty(PROPERTY, previousFixtureRoot);
  }

  @Test
  void selectsEachRequestedRevisionIndependently() throws IOException {
    Path oldFixture = writeFixture("older", "data", "older sample");
    Path newFixture = writeFixture("newer", "data", "newer sample");
    InterOpTester tester = new InterOpTester();

    assertThat(Path.of(tester.GetInterOpFile(FILE_NAME, "older").toString()))
        .isEqualTo(oldFixture);
    assertThat(Path.of(tester.GetInterOpFile(FILE_NAME, "newer").toString()))
        .isEqualTo(newFixture);
  }

  @Test
  void looksInTheRequestedSubdirectory() throws IOException {
    writeFixture("test-ref", "data", "different directory");
    Path fixture = writeFixture("test-ref", "external", "test sample");

    assertThat(Path.of(new InterOpTester()
            .GetInterOpFile(FILE_NAME, "test-ref", "external").toString()))
        .isEqualTo(fixture);
  }

  @Test
  void reportsTheExactMissingFixtureEvenWhenAnotherRevisionExists() throws IOException {
    writeFixture("older", "data", "older sample");
    Path missing = tempDir.resolve("local corpus/newer/data").resolve(FILE_NAME);

    assertThatThrownBy(() -> new InterOpTester().GetInterOpFile(FILE_NAME, "newer"))
        .isInstanceOf(FileNotFoundException.class)
        .hasMessageContaining(missing.toString());
  }

  @Test
  void localLookupDoesNotInitializeTheProxy() throws IOException {
    Path fixture = writeFixture("test-ref", "data", "test sample");
    String previousHost = System.setProperty("parquet.https.proxyHost", "127.0.0.1");
    String previousPort = System.setProperty("parquet.https.proxyPort", "65536");
    try {
      assertThat(Path.of(new InterOpTester()
              .GetInterOpFile(FILE_NAME, "test-ref").toString()))
          .isEqualTo(fixture);
    } finally {
      restoreProperty("parquet.https.proxyHost", previousHost);
      restoreProperty("parquet.https.proxyPort", previousPort);
    }
  }

  private static void restoreProperty(String property, String previousValue) {
    if (previousValue == null) {
      System.clearProperty(property);
    } else {
      System.setProperty(property, previousValue);
    }
  }

  private Path writeFixture(String ref, String subdirectory, String text) throws IOException {
    Path directory = Files.createDirectories(
        tempDir.resolve("local corpus").resolve(ref).resolve(subdirectory));
    return Files.writeString(directory.resolve(FILE_NAME), text);
  }
}
