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
package org.apache.parquet;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

public class SemanticVersionTest {
  @Test
  public void testCompare() {
    assertThat(new SemanticVersion(1, 8, 1)).isEqualByComparingTo(new SemanticVersion(1, 8, 1));
    assertThat(new SemanticVersion(1, 8, 0)).isLessThan(new SemanticVersion(1, 8, 1));
    assertThat(new SemanticVersion(1, 8, 2)).isGreaterThan(new SemanticVersion(1, 8, 1));

    assertThat(new SemanticVersion(1, 7, 0)).isLessThan(new SemanticVersion(1, 8, 0));
    assertThat(new SemanticVersion(1, 9, 0)).isGreaterThan(new SemanticVersion(1, 8, 0));

    assertThat(new SemanticVersion(0, 0, 0)).isLessThan(new SemanticVersion(1, 0, 0));
    assertThat(new SemanticVersion(2, 0, 0)).isGreaterThan(new SemanticVersion(1, 0, 0));

    assertThat(new SemanticVersion(1, 8, 100)).isLessThan(new SemanticVersion(1, 9, 0));

    assertThat(new SemanticVersion(1, 8, 0)).isGreaterThan(new SemanticVersion(1, 8, 0, true));
    assertThat(new SemanticVersion(1, 8, 0, true)).isEqualByComparingTo(new SemanticVersion(1, 8, 0, true));
    assertThat(new SemanticVersion(1, 8, 0, true)).isLessThan(new SemanticVersion(1, 8, 0));
  }

  @Test
  public void testSemverPrereleaseExamples() throws Exception {
    List<String> examples = List.of(
        "1.0.0-alpha",
        "1.0.0-alpha.1",
        "1.0.0-alpha.beta",
        "1.0.0-beta",
        "1.0.0-beta.2",
        "1.0.0-beta.11",
        "1.0.0-rc.1",
        "1.0.0");
    for (int i = 0; i < examples.size() - 1; i += 1) {
      assertLessThan(examples.get(i), examples.get(i + 1));
      assertEqualTo(examples.get(i), examples.get(i));
    }
    // the last one didn't get reflexively tested
    assertEqualTo(examples.get(examples.size() - 1), examples.get(examples.size() - 1));
  }

  @Test
  public void testSemverBuildInfoExamples() throws Exception {
    assertEqualTo("1.0.0-alpha+001", "1.0.0-alpha+001");
    assertEqualTo("1.0.0-alpha", "1.0.0-alpha+001");
    assertEqualTo("1.0.0+20130313144700", "1.0.0+20130313144700");
    assertEqualTo("1.0.0", "1.0.0+20130313144700");
    assertEqualTo("1.0.0-beta+exp.sha.5114f85", "1.0.0-beta+exp.sha.5114f85");
    assertEqualTo("1.0.0-beta", "1.0.0-beta+exp.sha.5114f85");
  }

  @Test
  public void testUnknownComparisons() throws Exception {
    // anything with unknown is lower precedence
    assertLessThan("1.0.0rc0-alpha+001", "1.0.0-alpha");
  }

  @Test
  public void testDistributionVersions() throws Exception {
    assertEqualTo("1.5.0-cdh5.5.0", "1.5.0-cdh5.5.0");
    assertLessThan("1.5.0-cdh5.5.0", "1.5.0-cdh5.5.1");
    assertLessThan("1.5.0-cdh5.5.0", "1.5.0-cdh5.5.1-SNAPSHOT");
    assertLessThan("1.5.0-cdh5.5.0", "1.5.0-cdh5.6.0");
    assertLessThan("1.5.0-cdh5.5.0", "1.5.0-cdh6.0.0");
    assertLessThan("1.5.0-cdh5.5.0", "1.5.0");
    // according to the semver spec, this is true :(
    assertLessThan("1.5.0-cdh5.5.0", "1.5.0-cdh5.5.0-SNAPSHOT");
  }

  @Test
  public void testParse() throws Exception {
    assertThat(SemanticVersion.parse("1.8.0")).isEqualTo(new SemanticVersion(1, 8, 0));
    assertThat(SemanticVersion.parse("1.8.0rc3")).isEqualTo(new SemanticVersion(1, 8, 0, true));
    assertThat(SemanticVersion.parse("1.8.0rc3-SNAPSHOT"))
        .isEqualTo(new SemanticVersion(1, 8, 0, "rc3", "SNAPSHOT", null));
    assertThat(SemanticVersion.parse("1.8.0-SNAPSHOT"))
        .isEqualTo(new SemanticVersion(1, 8, 0, null, "SNAPSHOT", null));
    assertThat(SemanticVersion.parse("1.5.0-cdh5.5.0"))
        .isEqualTo(new SemanticVersion(1, 5, 0, null, "cdh5.5.0", null));
  }

  @Test
  public void testToStringAllComponents() {
    assertThat(new SemanticVersion(1, 8, 0)).asString().isEqualTo("1.8.0");
    assertThat(new SemanticVersion(1, 8, 0, null, "SNAPSHOT", null))
        .asString()
        .isEqualTo("1.8.0-SNAPSHOT");
    assertThat(new SemanticVersion(1, 8, 0, null, null, "build123"))
        .asString()
        .isEqualTo("1.8.0+build123");
    assertThat(new SemanticVersion(1, 8, 0, null, "SNAPSHOT", "build123"))
        .asString()
        .isEqualTo("1.8.0-SNAPSHOT+build123");
    assertThat(new SemanticVersion(1, 8, 0, "rc3", null, null)).asString().isEqualTo("1.8.0rc3");
    assertThat(new SemanticVersion(1, 8, 0, "rc3", "SNAPSHOT", "build123"))
        .asString()
        .isEqualTo("1.8.0rc3-SNAPSHOT+build123");
  }

  @Test
  public void testToStringRoundTrip() throws Exception {
    List<String> versions = List.of(
        "1.8.0",
        "1.8.0-SNAPSHOT",
        "1.8.0+build123",
        "1.8.0-SNAPSHOT+build123",
        "1.8.0rc3",
        "1.8.0rc3-SNAPSHOT",
        "1.8.0rc3+build123",
        "1.5.0-cdh5.5.0");
    for (String version : versions) {
      assertThat(SemanticVersion.parse(version))
          .as("round-trip of %s", version)
          .asString()
          .isEqualTo(version);
    }
  }

  @Test
  public void testToStringUnknownBooleanConstructor() {
    SemanticVersion version = new SemanticVersion(1, 8, 0, true);
    assertThat(version.prerelease).isTrue();
    assertThat(version.unknown).isNull();
    assertThat(version).asString().isEqualTo("1.8.0");
    // comparison semantics are unchanged: unknown prerelease still sorts before the release
    assertThat(version).isLessThan(new SemanticVersion(1, 8, 0));
    assertThat(version).isEqualByComparingTo(new SemanticVersion(1, 8, 0, "rc3", null, null));
  }

  private static void assertLessThan(String a, String b) throws SemanticVersion.SemanticVersionParseException {
    assertThat(SemanticVersion.parse(a)).as(a + " should be < " + b).isLessThan(SemanticVersion.parse(b));
    assertThat(SemanticVersion.parse(b)).as(b + " should be > " + a).isGreaterThan(SemanticVersion.parse(a));
  }

  private static void assertEqualTo(String a, String b) throws SemanticVersion.SemanticVersionParseException {
    assertThat(SemanticVersion.parse(a))
        .as(a + " should equal " + b)
        .isEqualByComparingTo(SemanticVersion.parse(b));
  }
}
