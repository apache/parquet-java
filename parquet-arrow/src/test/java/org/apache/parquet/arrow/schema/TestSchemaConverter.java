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
package org.apache.parquet.arrow.schema;

import static java.util.Arrays.asList;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MILLIS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.NANOS;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.arrow.schema.SchemaMapping.ListTypeMapping;
import org.apache.parquet.arrow.schema.SchemaMapping.PrimitiveTypeMapping;
import org.apache.parquet.arrow.schema.SchemaMapping.RepeatedTypeMapping;
import org.apache.parquet.arrow.schema.SchemaMapping.StructTypeMapping;
import org.apache.parquet.arrow.schema.SchemaMapping.TypeMapping;
import org.apache.parquet.arrow.schema.SchemaMapping.TypeMappingVisitor;
import org.apache.parquet.arrow.schema.SchemaMapping.UnionTypeMapping;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.Paper;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * @see SchemaConverter
 */
public class TestSchemaConverter {
  @ParameterizedTest
  @ValueSource(strings = {"required", "optional"})
  public void testVectorAsFixedSizeList(String repetition) {
    String children = "repeated group list { required float element; }";
    MessageType vector = MessageTypeParser.parseMessageType(
        "message m { " + repetition + " group v (FINITE_VECTOR(5)) { " + children + " } }");
    SchemaMapping mapping = converter.fromParquet(vector);
    Field field = mapping.getArrowSchema().findField("v");
    assertThat(field.getType()).isEqualTo(new ArrowType.FixedSizeList(5));
    assertThat(field.isNullable()).isEqualTo(repetition.equals("optional"));
    assertThat(field.getChildren()).hasSize(1);
    assertThat(field.getChildren().get(0).getType())
        .isEqualTo(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
    assertThat(field.getChildren().get(0).isNullable()).isFalse();
    assertThat(mapping.getParquetSchema()).isEqualTo(vector);
    assertThat(converter.map(mapping.getArrowSchema(), vector).getParquetSchema())
        .isEqualTo(vector);
  }

  @TempDir
  private Path tempDir;

  private static Field field(String name, boolean nullable, ArrowType type, Field... children) {
    if (nullable) {
      return new Field(name, FieldType.nullable(type), asList(children));
    } else {
      return new Field(name, FieldType.notNullable(type), asList(children));
    }
  }

  private static Field field(String name, ArrowType type, Field... children) {
    return field(name, true, type, children);
  }

  private final Schema complexArrowSchema = new Schema(asList(
      field("a", false, new ArrowType.Int(8, true)),
      field(
          "b",
          new ArrowType.Struct(),
          field("c", new ArrowType.Int(16, true)),
          field("d", new ArrowType.Utf8())),
      field("e", new ArrowType.List(), field(null, new ArrowType.Date(DateUnit.DAY))),
      field("f", new ArrowType.FixedSizeList(1), field(null, new ArrowType.Date(DateUnit.DAY))),
      field("g", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
      field("h", new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC")),
      field("i", new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC")),
      field("j", new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)),
      field("k", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")),
      field("l", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)),
      field("m", new ArrowType.Interval(IntervalUnit.DAY_TIME)),
      field(
          "e",
          new ArrowType.Map(false),
          field(null, false, new ArrowType.Date(DateUnit.DAY)),
          field(null, true, new ArrowType.Utf8()))));

  private final MessageType complexParquetSchema = Types.buildMessage()
      .addField(Types.optional(INT32).as(LogicalTypeAnnotation.intType(8)).named("a"))
      .addField(Types.optionalGroup()
          .addField(Types.optional(INT32)
              .as(LogicalTypeAnnotation.intType(16))
              .named("c"))
          .addField(Types.optional(BINARY)
              .as(LogicalTypeAnnotation.stringType())
              .named("d"))
          .named("b"))
      .addField(Types.optionalList()
          .setElementType(Types.optional(INT32)
              .as(LogicalTypeAnnotation.dateType())
              .named("element"))
          .named("e"))
      .addField(Types.optionalList()
          .setElementType(Types.optional(INT32)
              .as(LogicalTypeAnnotation.dateType())
              .named("element"))
          .named("f"))
      .addField(Types.optional(FLOAT).named("g"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, MILLIS))
          .named("h"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, NANOS))
          .named("i"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(false, MILLIS))
          .named("j"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, MICROS))
          .named("k"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(false, MICROS))
          .named("l"))
      .addField(Types.optional(FIXED_LEN_BYTE_ARRAY)
          .length(12)
          .as(LogicalTypeAnnotation.intervalType())
          .named("m"))
      .addField(Types.optionalMap()
          .key(Types.optional(INT32)
              .as(LogicalTypeAnnotation.dateType())
              .named("key"))
          .value(Types.optional(BINARY)
              .as(LogicalTypeAnnotation.stringType())
              .named("value"))
          .named("e"))
      .named("root");

  private final Schema allTypesArrowSchema = new Schema(asList(
      field("a", false, new ArrowType.Null()),
      field("b", new ArrowType.Struct(), field("ba", new ArrowType.Null())),
      field("c", new ArrowType.List(), field("ca", new ArrowType.Null())),
      field("d", new ArrowType.FixedSizeList(1), field("da", new ArrowType.Null())),
      field("e", new ArrowType.Union(UnionMode.Sparse, new int[] {1, 2, 3}), field("ea", new ArrowType.Null())),
      field("f", new ArrowType.Int(8, true)),
      field("f1", new ArrowType.Int(16, true)),
      field("f2", new ArrowType.Int(32, true)),
      field("f3", new ArrowType.Int(64, true)),
      field("f4", new ArrowType.Int(8, false)),
      field("f5", new ArrowType.Int(16, false)),
      field("f6", new ArrowType.Int(32, false)),
      field("f7", new ArrowType.Int(64, false)),
      field("g", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
      field("g1", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
      field("h", new ArrowType.Utf8()),
      field("i", new ArrowType.Binary()),
      field("j", new ArrowType.Bool()),
      field("k", new ArrowType.Decimal(5, 5)),
      field("k1", new ArrowType.Decimal(15, 5)),
      field("k2", new ArrowType.Decimal(25, 5)),
      field("l", new ArrowType.Date(DateUnit.DAY)),
      field("m", new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
      field("n", new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC")),
      field("o", new ArrowType.Interval(IntervalUnit.DAY_TIME)),
      field("o1", new ArrowType.Interval(IntervalUnit.YEAR_MONTH)),
      field("p", new ArrowType.Time(TimeUnit.NANOSECOND, 64)),
      field("q", new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC"))));

  private final MessageType allTypesParquetSchema = Types.buildMessage()
      .addField(Types.optional(BINARY).named("a"))
      .addField(Types.optionalGroup()
          .addField(Types.optional(BINARY).named("ba"))
          .named("b"))
      .addField(Types.optionalList()
          .setElementType(Types.optional(BINARY).named("element"))
          .named("c"))
      .addField(Types.optionalList()
          .setElementType(Types.optional(BINARY).named("element"))
          .named("d"))
      .addField(Types.optionalGroup()
          .addField(Types.optional(BINARY).named("ea"))
          .named("e"))
      .addField(Types.optional(INT32).as(LogicalTypeAnnotation.intType(8)).named("f"))
      .addField(
          Types.optional(INT32).as(LogicalTypeAnnotation.intType(16)).named("f1"))
      .addField(
          Types.optional(INT32).as(LogicalTypeAnnotation.intType(32)).named("f2"))
      .addField(
          Types.optional(INT64).as(LogicalTypeAnnotation.intType(64)).named("f3"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.intType(8, false))
          .named("f4"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.intType(16, false))
          .named("f5"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.intType(32, false))
          .named("f6"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.intType(64, false))
          .named("f7"))
      .addField(Types.optional(FLOAT).named("g"))
      .addField(Types.optional(DOUBLE).named("g1"))
      .addField(Types.optional(BINARY)
          .as(LogicalTypeAnnotation.stringType())
          .named("h"))
      .addField(Types.optional(BINARY).named("i"))
      .addField(Types.optional(BOOLEAN).named("j"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.decimalType(5, 5))
          .named("k"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.decimalType(5, 15))
          .named("k1"))
      .addField(Types.optional(BINARY)
          .as(LogicalTypeAnnotation.decimalType(5, 25))
          .named("k2"))
      .addField(Types.optional(INT32).as(LogicalTypeAnnotation.dateType()).named("l"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.timeType(false, MILLIS))
          .named("m"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, MILLIS))
          .named("n"))
      .addField(Types.optional(FIXED_LEN_BYTE_ARRAY)
          .length(12)
          .as(LogicalTypeAnnotation.intervalType())
          .named("o"))
      .addField(Types.optional(FIXED_LEN_BYTE_ARRAY)
          .length(12)
          .as(LogicalTypeAnnotation.intervalType())
          .named("o1"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timeType(false, NANOS))
          .named("p"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, NANOS))
          .named("q"))
      .named("root");

  private final Schema supportedTypesArrowSchema = new Schema(asList(
      field("b", new ArrowType.Struct(), field("ba", new ArrowType.Binary())),
      field("c", new ArrowType.List(), field(null, new ArrowType.Binary())),
      field("e", new ArrowType.Int(8, true)),
      field("e1", new ArrowType.Int(16, true)),
      field("e2", new ArrowType.Int(32, true)),
      field("e3", new ArrowType.Int(64, true)),
      field("e4", new ArrowType.Int(8, false)),
      field("e5", new ArrowType.Int(16, false)),
      field("e6", new ArrowType.Int(32, false)),
      field("e7", new ArrowType.Int(64, false)),
      field("f", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
      field("f1", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
      field("g", new ArrowType.Utf8()),
      field("h", new ArrowType.Binary()),
      field("i", new ArrowType.Bool()),
      field("j", new ArrowType.Decimal(5, 5)),
      field("j1", new ArrowType.Decimal(15, 5)),
      field("j2", new ArrowType.Decimal(25, 5)),
      field("k", new ArrowType.Date(DateUnit.DAY)),
      field("l", new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
      field("m", new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC")),
      field("n", new ArrowType.Time(TimeUnit.NANOSECOND, 64)),
      field("o", new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC"))));

  private final MessageType supportedTypesParquetSchema = Types.buildMessage()
      .addField(Types.optionalGroup()
          .addField(Types.optional(BINARY).named("ba"))
          .named("b"))
      .addField(Types.optionalList()
          .setElementType(Types.optional(BINARY).named("element"))
          .named("c"))
      .addField(Types.optional(INT32).as(LogicalTypeAnnotation.intType(8)).named("e"))
      .addField(
          Types.optional(INT32).as(LogicalTypeAnnotation.intType(16)).named("e1"))
      .addField(
          Types.optional(INT32).as(LogicalTypeAnnotation.intType(32)).named("e2"))
      .addField(
          Types.optional(INT64).as(LogicalTypeAnnotation.intType(64)).named("e3"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.intType(8, false))
          .named("e4"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.intType(16, false))
          .named("e5"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.intType(32, false))
          .named("e6"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.intType(64, false))
          .named("e7"))
      .addField(Types.optional(FLOAT).named("f"))
      .addField(Types.optional(DOUBLE).named("f1"))
      .addField(Types.optional(BINARY)
          .as(LogicalTypeAnnotation.stringType())
          .named("g"))
      .addField(Types.optional(BINARY).named("h"))
      .addField(Types.optional(BOOLEAN).named("i"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.decimalType(5, 5))
          .named("j"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.decimalType(5, 15))
          .named("j1"))
      .addField(Types.optional(BINARY)
          .as(LogicalTypeAnnotation.decimalType(5, 25))
          .named("j2"))
      .addField(Types.optional(INT32).as(LogicalTypeAnnotation.dateType()).named("k"))
      .addField(Types.optional(INT32)
          .as(LogicalTypeAnnotation.timeType(false, MILLIS))
          .named("l"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, MILLIS))
          .named("m"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timeType(true, NANOS))
          .named("n"))
      .addField(Types.optional(INT64)
          .as(LogicalTypeAnnotation.timestampType(true, NANOS))
          .named("o"))
      .named("root");

  private final Schema paperArrowSchema = new Schema(asList(
      field("DocId", false, new ArrowType.Int(64, true)),
      field(
          "Links",
          new ArrowType.Struct(),
          field("Backward", false, new ArrowType.List(), field(null, false, new ArrowType.Int(64, true))),
          field("Forward", false, new ArrowType.List(), field(null, false, new ArrowType.Int(64, true)))),
      field(
          "Name",
          false,
          new ArrowType.List(),
          field(
              null,
              false,
              new ArrowType.Struct(),
              field(
                  "Language",
                  false,
                  new ArrowType.List(),
                  field(
                      null,
                      false,
                      new ArrowType.Struct(),
                      field("Code", false, new ArrowType.Binary()),
                      field("Country", new ArrowType.Binary()))),
              field("Url", new ArrowType.Binary())))));

  private final SchemaConverter converter = new SchemaConverter();

  @Test
  public void testComplexArrowToParquet() {
    MessageType parquet = converter.fromArrow(complexArrowSchema).getParquetSchema();
    assertThat(parquet).asString().isEqualTo(complexParquetSchema.toString()); // easier to read
    assertThat(parquet).isEqualTo(complexParquetSchema);
  }

  @Test
  public void testAllArrowToParquet() {
    MessageType parquet = converter.fromArrow(allTypesArrowSchema).getParquetSchema();
    assertThat(parquet).asString().isEqualTo(allTypesParquetSchema.toString()); // easier to read
    assertThat(parquet).isEqualTo(allTypesParquetSchema);
  }

  @Test
  public void testSupportedParquetToArrow() {
    Schema arrow = converter.fromParquet(supportedTypesParquetSchema).getArrowSchema();
    assertThat(arrow).isEqualTo(supportedTypesArrowSchema);
  }

  @Test
  public void testRepeatedParquetToArrow() {
    Schema arrow = converter.fromParquet(Paper.schema).getArrowSchema();
    assertThat(arrow).isEqualTo(paperArrowSchema);
  }

  @Test
  public void testAllMap() {
    SchemaMapping map = converter.map(allTypesArrowSchema, allTypesParquetSchema);
    assertThat(toSummaryString(map))
        .isEqualTo(
            "p, s<p>, l<p>, l<p>, u<p>, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p, p");
  }

  private String toSummaryString(SchemaMapping map) {
    List<TypeMapping> fields = map.getChildren();
    return toSummaryString(fields);
  }

  private String toSummaryString(List<TypeMapping> fields) {
    final StringBuilder sb = new StringBuilder();
    for (TypeMapping typeMapping : fields) {
      if (sb.length() != 0) {
        sb.append(", ");
      }
      sb.append(typeMapping.accept(new TypeMappingVisitor<String>() {
        @Override
        public String visit(PrimitiveTypeMapping primitiveTypeMapping) {
          return "p";
        }

        @Override
        public String visit(StructTypeMapping structTypeMapping) {
          return "s";
        }

        @Override
        public String visit(UnionTypeMapping unionTypeMapping) {
          return "u";
        }

        @Override
        public String visit(ListTypeMapping listTypeMapping) {
          return "l";
        }

        @Override
        public String visit(SchemaMapping.MapTypeMapping mapTypeMapping) {
          return "m";
        }

        @Override
        public String visit(RepeatedTypeMapping repeatedTypeMapping) {
          return "r";
        }
      }));
      if (typeMapping.getChildren() != null && !typeMapping.getChildren().isEmpty()) {
        sb.append("<")
            .append(toSummaryString(typeMapping.getChildren()))
            .append(">");
      }
    }
    return sb.toString();
  }

  @Test
  public void testRepeatedMap() throws IOException {
    SchemaMapping map = converter.map(paperArrowSchema, Paper.schema);
    assertThat(toSummaryString(map)).isEqualTo("p, s<r<p>, r<p>>, r<s<r<s<p, p>>, p>>");
  }

  @Test
  public void testArrowTimeSecondToParquet() {
    assertThatThrownBy(() -> converter
            .fromArrow(new Schema(asList(field("a", new ArrowType.Time(TimeUnit.SECOND, 32)))))
            .getParquetSchema())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Unsupported type Time(SECOND, 32)");
  }

  @Test
  public void testArrowTimeMillisecondToParquet() {
    MessageType expected = converter
        .fromArrow(new Schema(asList(field("a", new ArrowType.Time(TimeUnit.MILLISECOND, 32)))))
        .getParquetSchema();
    assertThat(Types.buildMessage()
            .addField(Types.optional(INT32)
                .as(LogicalTypeAnnotation.timeType(false, MILLIS))
                .named("a"))
            .named("root"))
        .isEqualTo(expected);
  }

  @Test
  public void testArrowTimeMicrosecondToParquet() {
    MessageType expected = converter
        .fromArrow(new Schema(asList(field("a", new ArrowType.Time(TimeUnit.MICROSECOND, 64)))))
        .getParquetSchema();
    assertThat(Types.buildMessage()
            .addField(Types.optional(INT64)
                .as(LogicalTypeAnnotation.timeType(false, MICROS))
                .named("a"))
            .named("root"))
        .isEqualTo(expected);
  }

  @Test
  public void testParquetInt32TimeMillisToArrow() {
    MessageType parquet = Types.buildMessage()
        .addField(Types.optional(INT32)
            .as(LogicalTypeAnnotation.timeType(false, MILLIS))
            .named("a"))
        .named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Time(TimeUnit.MILLISECOND, 32))));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testParquetInt64TimeMicrosToArrow() {
    MessageType parquet = Types.buildMessage()
        .addField(Types.optional(INT64)
            .as(LogicalTypeAnnotation.timeType(false, MICROS))
            .named("a"))
        .named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Time(TimeUnit.MICROSECOND, 64))));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testParquetFixedBinaryToArrow() {
    MessageType parquet = Types.buildMessage()
        .addField(Types.optional(FIXED_LEN_BYTE_ARRAY).length(12).named("a"))
        .named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.FixedSizeBinary(12))));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testArrowFixedBinaryToParquet() {
    for (int byteWidth : new int[] {1, 12, 16, 32}) {
      Schema arrow = new Schema(asList(field("a", new ArrowType.FixedSizeBinary(byteWidth))));
      MessageType expected = Types.buildMessage()
          .addField(Types.optional(FIXED_LEN_BYTE_ARRAY)
              .length(byteWidth)
              .named("a"))
          .named("root");
      assertThat(converter.fromArrow(arrow).getParquetSchema()).isEqualTo(expected);
    }
  }

  @Test
  public void testArrowZeroWidthBinaryToParquet() {
    Schema arrow = new Schema(asList(field("a", new ArrowType.FixedSizeBinary(0))));
    MessageType expected =
        Types.buildMessage().addField(Types.optional(BINARY).named("a")).named("root");
    assertThat(converter.fromArrow(arrow).getParquetSchema()).isEqualTo(expected);
  }

  @Test
  public void testFixedBinaryFileRoundTrip() throws IOException {
    byte[] value = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);
    Schema arrow = new Schema(asList(field("fingerprint", new ArrowType.FixedSizeBinary(value.length))));
    MessageType parquet = converter.fromArrow(arrow).getParquetSchema();
    SimpleGroupFactory groups = new SimpleGroupFactory(parquet);
    PlainParquetConfiguration conf = new PlainParquetConfiguration();
    Path file = tempDir.resolve("fixed-binary.parquet");
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
        .withType(parquet)
        .withConf(conf)
        .build()) {
      writer.write(groups.newGroup().append("fingerprint", Binary.fromConstantByteArray(value)));
      writer.write(groups.newGroup());
    }

    try (ParquetFileReader reader = ParquetFileReader.open(
        new LocalInputFile(file), ParquetReadOptions.builder(conf).build())) {
      MessageType stored = reader.getFooter().getFileMetaData().getSchema();
      Schema restored = converter.fromParquet(stored).getArrowSchema();
      try (PageReadStore rows = reader.readNextRowGroup()) {
        assertThat(rows.getRowCount()).isEqualTo(2);
        RecordReader<Group> records = new ColumnIOFactory()
            .getColumnIO(stored)
            .getRecordReader(rows, new GroupRecordConverter(stored));
        assertThat(records.read().getBinary("fingerprint", 0).getBytes())
            .isEqualTo(value);
        assertThat(records.read().getFieldRepetitionCount("fingerprint"))
            .isZero();
      }
      System.out.println("stored_type="
          + stored.getType("fingerprint").asPrimitiveType().getPrimitiveTypeName());
      System.out.println("stored_width="
          + stored.getType("fingerprint").asPrimitiveType().getTypeLength());
      System.out.println(
          "restored_type=" + restored.getFields().get(0).getType().getTypeID());
      System.out.println("rows=2, payload_preserved=true, null_preserved=true");
      assertThat(restored).isEqualTo(arrow);
    }
  }

  @Test
  public void testParquetMapToArrow() {
    GroupType mapType = Types.requiredMap().key(INT32).optionalValue(INT64).named("myMap");
    MessageType parquet = Types.buildMessage().addField(mapType).named("root");
    Schema expected = new Schema(asList(field(
        "myMap",
        new ArrowType.Map(false),
        field(null, false, new ArrowType.Int(32, true)),
        field(null, true, new ArrowType.Int(64, true)))));
    SchemaMapping mapping = converter.fromParquet(parquet);
    Schema actual = mapping.getArrowSchema();

    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void testParquetFixedBinaryToArrowDecimal() {
    MessageType parquet = Types.buildMessage()
        .addField(Types.optional(FIXED_LEN_BYTE_ARRAY)
            .length(5)
            .as(LogicalTypeAnnotation.decimalType(2, 8))
            .named("a"))
        .named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Decimal(8, 2))));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testParquetInt96ToArrowBinary() {
    MessageType parquet =
        Types.buildMessage().addField(Types.optional(INT96).named("a")).named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Binary())));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testParquetInt96ToArrowTimestamp() {
    final SchemaConverter converterInt96ToTimestamp = new SchemaConverter(true);
    MessageType parquet =
        Types.buildMessage().addField(Types.optional(INT96).named("a")).named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Timestamp(TimeUnit.NANOSECOND, null))));
    assertThat(converterInt96ToTimestamp.fromParquet(parquet).getArrowSchema())
        .isEqualTo(expected);
  }

  @Test
  public void testParquetInt64TimeMillisToArrow() {
    assertThatThrownBy(() -> converter.fromParquet(Types.buildMessage()
            .addField(Types.optional(INT64)
                .as(LogicalTypeAnnotation.timeType(false, MILLIS))
                .named("a"))
            .named("root")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("TIME(MILLIS,false) can only annotate [INT32]");
  }

  @Test
  public void testParquetInt32TimeMicrosToArrow() {
    assertThatThrownBy(() -> converter.fromParquet(Types.buildMessage()
            .addField(Types.optional(INT32)
                .as(LogicalTypeAnnotation.timeType(false, MICROS))
                .named("a"))
            .named("root")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("TIME(MICROS,false) can only annotate [INT64]");
  }

  @Test
  public void testArrowTimestampSecondToParquet() {
    assertThatThrownBy(() -> converter
            .fromArrow(new Schema(asList(field("a", new ArrowType.Timestamp(TimeUnit.SECOND, "UTC")))))
            .getParquetSchema())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Unsupported type Timestamp(SECOND, UTC)");
  }

  @Test
  public void testArrowTimestampMillisecondToParquet() {
    MessageType expected = converter
        .fromArrow(new Schema(asList(field("a", new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC")))))
        .getParquetSchema();
    assertThat(Types.buildMessage()
            .addField(Types.optional(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, MILLIS))
                .named("a"))
            .named("root"))
        .isEqualTo(expected);
  }

  @Test
  public void testArrowTimestampMicrosecondToParquet() {
    MessageType expected = converter
        .fromArrow(new Schema(asList(field("a", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")))))
        .getParquetSchema();
    assertThat(Types.buildMessage()
            .addField(Types.optional(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, MICROS))
                .named("a"))
            .named("root"))
        .isEqualTo(expected);
  }

  @Test
  public void testParquetInt64TimestampMillisToArrow() {
    MessageType parquet = Types.buildMessage()
        .addField(Types.optional(INT64)
            .as(LogicalTypeAnnotation.timestampType(true, MILLIS))
            .named("a"))
        .named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC"))));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testParquetInt64TimestampMicrosToArrow() {
    MessageType parquet = Types.buildMessage()
        .addField(Types.optional(INT64)
            .as(LogicalTypeAnnotation.timestampType(true, MICROS))
            .named("a"))
        .named("root");
    Schema expected = new Schema(asList(field("a", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"))));
    assertThat(converter.fromParquet(parquet).getArrowSchema()).isEqualTo(expected);
  }

  @Test
  public void testParquetInt32TimestampMillisToArrow() {
    assertThatThrownBy(() -> converter.fromParquet(Types.buildMessage()
            .addField(Types.optional(INT32)
                .as(LogicalTypeAnnotation.timestampType(false, MILLIS))
                .named("a"))
            .named("root")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("TIMESTAMP(MILLIS,false) can only annotate [INT64, FIXED_LEN_BYTE_ARRAY(12)]");
  }

  @Test
  public void testParquetInt32TimestampMicrosToArrow() {
    assertThatThrownBy(() -> converter.fromParquet(Types.buildMessage()
            .addField(Types.optional(INT32)
                .as(LogicalTypeAnnotation.timestampType(false, MICROS))
                .named("a"))
            .named("root")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("TIMESTAMP(MICROS,false) can only annotate [INT64, FIXED_LEN_BYTE_ARRAY(12)]");
  }
}
