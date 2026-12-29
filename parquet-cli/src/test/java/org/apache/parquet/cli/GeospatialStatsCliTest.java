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

import static org.apache.parquet.schema.LogicalTypeAnnotation.geometryType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

class GeospatialStatsCliTest extends CliTestBase {

  @Test
  void printsBoundsAndTypesForGeometryColumn() throws Exception {
    Path input = getTempFolder().toPath().resolve("sample points.parquet");
    MessageType schema = Types.buildMessage()
        .required(INT32)
        .named("id")
        .required(BINARY)
        .as(geometryType(null))
        .named("location")
        .named("places");
    SimpleGroupFactory groups = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(input))
        .withType(schema)
        .build()) {
      writer.write(groups.newGroup().append("id", 1).append("location", wkbPoint(-3, 8)));
      writer.write(groups.newGroup().append("id", 2).append("location", wkbPoint(5, 2)));
    }

    CliResult result = cli("geospatial-stats", input.toString());

    assertThat(result.exitCode()).as(result.output()).isZero();
    assertThat(result.output()).contains("File path: " + input, "Row group 0");
    assertThat(result.output().lines())
        .anySatisfy(line -> assertThat(line)
            .startsWith("[location]")
            .contains("xMin=-3.0, xMax=5.0, yMin=2.0, yMax=8.0", "Point (XY)"));
    assertThat(result.output().lines())
        .anySatisfy(line -> assertThat(line).isEqualToNormalizingWhitespace("[id] - -"));
  }

  @Test
  void rejectsMultipleInputFiles() throws Exception {
    String input = parquetFile().getAbsolutePath();
    CliResult result = cli("geospatial-stats", input, input);

    assertThat(result.exitCode()).isNotZero();
    assertThat(result.output()).contains("Cannot process multiple Parquet files");
  }

  private static Binary wkbPoint(double x, double y) {
    ByteBuffer point = ByteBuffer.allocate(1 + Integer.BYTES + 2 * Double.BYTES);
    point.put((byte) 0).putInt(1); // Big-endian WKB, Point (XY)
    point.putDouble(x).putDouble(y);
    return Binary.fromConstantByteArray(point.array());
  }
}
