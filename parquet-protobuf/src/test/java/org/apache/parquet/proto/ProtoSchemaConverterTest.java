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
package org.apache.parquet.proto;

import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.base.Joiner;
import com.google.protobuf.Message;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.proto.test.TestProto3;
import org.apache.parquet.proto.test.TestProtobuf;
import org.apache.parquet.proto.test.Trees;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;

public class ProtoSchemaConverterTest {

  private static final int PAR_RECURSION_DEPTH = 2;
  private static final Joiner JOINER = Joiner.on(System.getProperty("line.separator"));

  /**
   * Converts given pbClass to parquet schema and compares it with expected parquet schema.
   */
  private static void testConversion(
      Class<? extends Message> pbClass,
      String parquetSchemaString,
      boolean parquetSpecsCompliant,
      boolean unwrapWrappers) {
    testConversion(
        pbClass, parquetSchemaString, new ProtoSchemaConverter(parquetSpecsCompliant, 5, unwrapWrappers));
  }

  private static void testConversion(Class<? extends Message> pbClass, String parquetSchemaString) {
    testConversion(pbClass, parquetSchemaString, true, false);
  }

  private static void testConversion(
      Class<? extends Message> pbClass, String parquetSchemaString, ProtoSchemaConverter converter) {
    MessageType schema = converter.convert(pbClass);
    MessageType expectedMT = MessageTypeParser.parseMessageType(parquetSchemaString);
    assertThat(schema).asString().isEqualTo(expectedMT.toString());
  }

  private void testConversion(
      Class<? extends Message> pbClass, String parquetSchemaString, boolean parquetSpecsCompliant)
      throws Exception {
    testConversion(pbClass, parquetSchemaString, parquetSpecsCompliant, false);
  }

  /**
   * Tests that all protocol buffer datatypes are converted to correct parquet datatypes.
   */
  @Test
  public void testConvertAllDatatypes() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.SchemaConverterAllDatatypes {",
        "  optional double optionalDouble = 1;",
        "  optional float optionalFloat = 2;",
        "  optional int32 optionalInt32 = 3;",
        "  optional int64 optionalInt64 = 4;",
        "  optional int32 optionalUInt32 = 5;",
        "  optional int64 optionalUInt64 = 6;",
        "  optional int32 optionalSInt32 = 7;",
        "  optional int64 optionalSInt64 = 8;",
        "  optional int32 optionalFixed32 = 9;",
        "  optional int64 optionalFixed64 = 10;",
        "  optional int32 optionalSFixed32 = 11;",
        "  optional int64 optionalSFixed64 = 12;",
        "  optional boolean optionalBool = 13;",
        "  optional binary optionalString (UTF8) = 14;",
        "  optional binary optionalBytes = 15;",
        "  optional group optionalMessage = 16 {",
        "    optional int32 someId = 3;",
        "  }",
        "  optional group pbgroup = 17 {",
        "    optional int32 groupInt = 2;",
        "  }",
        " optional binary optionalEnum (ENUM)  = 18;",
        "}");

    testConversion(TestProtobuf.SchemaConverterAllDatatypes.class, expectedSchema);
  }

  /**
   * Tests that all protocol buffer datatypes are converted to correct parquet datatypes.
   */
  @Test
  public void testProto3ConvertAllDatatypes() {
    String expectedSchema = JOINER.join(
        "message TestProto3.SchemaConverterAllDatatypes {",
        "  optional double optionalDouble = 1;",
        "  optional float optionalFloat = 2;",
        "  optional int32 optionalInt32 = 3;",
        "  optional int64 optionalInt64 = 4;",
        "  optional int32 optionalUInt32 = 5;",
        "  optional int64 optionalUInt64 = 6;",
        "  optional int32 optionalSInt32 = 7;",
        "  optional int64 optionalSInt64 = 8;",
        "  optional int32 optionalFixed32 = 9;",
        "  optional int64 optionalFixed64 = 10;",
        "  optional int32 optionalSFixed32 = 11;",
        "  optional int64 optionalSFixed64 = 12;",
        "  optional boolean optionalBool = 13;",
        "  optional binary optionalString (UTF8) = 14;",
        "  optional binary optionalBytes = 15;",
        "  optional group optionalMessage = 16 {",
        "    optional int32 someId = 3;",
        "  }",
        "  optional binary optionalEnum (ENUM) = 18;",
        "  optional int32 someInt32 = 19;",
        "  optional binary someString (UTF8) = 20;",
        "  optional group optionalMap (MAP) = 21 {",
        "    repeated group key_value {",
        "      required int64 key;",
        "      optional group value {",
        "        optional int32 someId = 3;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProto3.SchemaConverterAllDatatypes.class, expectedSchema);
  }

  @Test
  public void testConvertRepetition() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.SchemaConverterRepetition {",
        "  optional int32 optionalPrimitive = 1;",
        "  required int32 requiredPrimitive = 2;",
        "  optional group repeatedPrimitive (LIST) = 3 {",
        "    repeated group list {",
        "      required int32 element;",
        "    }",
        "  }",
        "  optional group optionalMessage = 7 {",
        "    optional int32 someId = 3;",
        "  }",
        "  required group requiredMessage = 8 {",
        "    optional int32 someId= 3;",
        "  }",
        "  optional group repeatedMessage (LIST) = 9 {",
        "    repeated group list {",
        "      optional group element {",
        "        optional int32 someId = 3;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProtobuf.SchemaConverterRepetition.class, expectedSchema);
  }

  @Test
  public void testProto3ConvertRepetition() {
    String expectedSchema = JOINER.join(
        "message TestProto3.SchemaConverterRepetition {",
        "  optional int32 optionalPrimitive = 1;",
        "  optional group repeatedPrimitive (LIST) = 3 {",
        "    repeated group list {",
        "      required int32 element;",
        "    }",
        "  }",
        "  optional group optionalMessage = 7 {",
        "    optional int32 someId = 3;",
        "  }",
        "  optional group repeatedMessage (LIST) = 9 {",
        "    repeated group list {",
        "      optional group element {",
        "        optional int32 someId = 3;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProto3.SchemaConverterRepetition.class, expectedSchema);
  }

  @Test
  public void testConvertRepeatedIntMessage() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.RepeatedIntMessage {",
        "  optional group repeatedInt (LIST) = 1 {",
        "    repeated group list {",
        "      required int32 element;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProtobuf.RepeatedIntMessage.class, expectedSchema);
  }

  @Test
  public void testConvertRepeatedIntMessageNonSpecsCompliant() {
    String expectedSchema =
        JOINER.join("message TestProtobuf.RepeatedIntMessage {", "  repeated int32 repeatedInt = 1;", "}");

    testConversion(TestProtobuf.RepeatedIntMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testProto3ConvertRepeatedIntMessage() {
    String expectedSchema = JOINER.join(
        "message TestProto3.RepeatedIntMessage {",
        "  optional group repeatedInt (LIST) = 1 {",
        "    repeated group list {",
        "      required int32 element;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProto3.RepeatedIntMessage.class, expectedSchema);
  }

  @Test
  public void testProto3ConvertRepeatedIntMessageNonSpecsCompliant() {
    String expectedSchema =
        JOINER.join("message TestProto3.RepeatedIntMessage {", "  repeated int32 repeatedInt = 1;", "}");

    testConversion(TestProto3.RepeatedIntMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testConvertRepeatedInnerMessage() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.RepeatedInnerMessage {",
        "  optional group repeatedInnerMessage (LIST) = 1 {",
        "    repeated group list {",
        "      optional group element {",
        "        optional binary one (UTF8) = 1;",
        "        optional binary two (UTF8) = 2;",
        "        optional binary three (UTF8) = 3;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProtobuf.RepeatedInnerMessage.class, expectedSchema);
  }

  @Test
  public void testConvertRepeatedInnerMessageNonSpecsCompliant() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.RepeatedInnerMessage {",
        "  repeated group repeatedInnerMessage = 1 {",
        "    optional binary one (UTF8) = 1;",
        "    optional binary two (UTF8) = 2;",
        "    optional binary three (UTF8) = 3;",
        "  }",
        "}");

    testConversion(TestProtobuf.RepeatedInnerMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testProto3ConvertRepeatedInnerMessage() {
    String expectedSchema = JOINER.join(
        "message TestProto3.RepeatedInnerMessage {",
        "  optional group repeatedInnerMessage (LIST) = 1 {",
        "    repeated group list {",
        "      optional group element {",
        "        optional binary one (UTF8) = 1;",
        "        optional binary two (UTF8) = 2;",
        "        optional binary three (UTF8) = 3;",
        "      }",
        "    }",
        "  }",
        "}");

    testConversion(TestProto3.RepeatedInnerMessage.class, expectedSchema);
  }

  @Test
  public void testProto3ConvertRepeatedInnerMessageNonSpecsCompliant() {
    String expectedSchema = JOINER.join(
        "message TestProto3.RepeatedInnerMessage {",
        "  repeated group repeatedInnerMessage = 1 {",
        "    optional binary one (UTF8) = 1;",
        "    optional binary two (UTF8) = 2;",
        "    optional binary three (UTF8) = 3;",
        "  }",
        "}");

    testConversion(TestProto3.RepeatedInnerMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testConvertMapIntMessage() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.MapIntMessage {",
        "  optional group mapInt (MAP) = 1 {",
        "    repeated group key_value {",
        "      required int32 key;",
        "      optional int32 value;",
        "    }",
        "  }",
        "}");

    testConversion(TestProtobuf.MapIntMessage.class, expectedSchema);
  }

  @Test
  public void testConvertMapIntMessageNonSpecsCompliant() {
    String expectedSchema = JOINER.join(
        "message TestProtobuf.MapIntMessage {",
        "  repeated group mapInt = 1 {",
        "    optional int32 key = 1;",
        "    optional int32 value = 2;",
        "  }",
        "}");

    testConversion(TestProtobuf.MapIntMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testProto3ConvertMapIntMessage() {
    String expectedSchema = JOINER.join(
        "message TestProto3.MapIntMessage {",
        "  optional group mapInt (MAP) = 1 {",
        "    repeated group key_value {",
        "      required int32 key;",
        "      optional int32 value;",
        "    }",
        "  }",
        "}");

    testConversion(TestProto3.MapIntMessage.class, expectedSchema);
  }

  @Test
  public void testProto3ConvertMapIntMessageNonSpecsCompliant() {
    String expectedSchema = JOINER.join(
        "message TestProto3.MapIntMessage {",
        "  repeated group mapInt = 1 {",
        "    optional int32 key = 1;",
        "    optional int32 value = 2;",
        "  }",
        "}");

    testConversion(TestProto3.MapIntMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testProto3ConvertDateTimeMessageWrapped() throws Exception {
    String expectedSchema = "message TestProto3.DateTimeMessage {\n" + "  optional group timestamp = 1 {\n"
        + "    optional int64 seconds = 1;\n"
        + "    optional int32 nanos = 2;\n"
        + "  }\n"
        + "  optional group date = 2 {\n"
        + "    optional int32 year = 1;\n"
        + "    optional int32 month = 2;\n"
        + "    optional int32 day = 3;\n"
        + "  }\n"
        + "  optional group time = 3 {\n"
        + "    optional int32 hours = 1;\n"
        + "    optional int32 minutes = 2;\n"
        + "    optional int32 seconds = 3;\n"
        + "    optional int32 nanos = 4;\n"
        + "  }\n"
        + "}";

    testConversion(TestProto3.DateTimeMessage.class, expectedSchema, false, false);
  }

  @Test
  public void testProto3ConvertDateTimeMessageUnwrapped() throws Exception {
    String expectedSchema =
        "message TestProto3.DateTimeMessage {\n" + "  optional int64 timestamp (TIMESTAMP(NANOS,true)) = 1;\n"
            + "  optional int32 date (DATE) = 2;\n"
            + "  optional int64 time (TIME(NANOS,true)) = 3;\n"
            + "}";

    testConversion(TestProto3.DateTimeMessage.class, expectedSchema, false, true);
  }

  @Test
  public void testProto3ConvertTimestampUnwrappedWithMicros() throws Exception {
    String expectedSchema =
        "message TestProto3.DateTimeMessage {\n" + "  optional int64 timestamp (TIMESTAMP(MICROS,true)) = 1;\n"
            + "  optional int32 date (DATE) = 2;\n"
            + "  optional int64 time (TIME(NANOS,true)) = 3;\n"
            + "}";

    testConversion(
        TestProto3.DateTimeMessage.class,
        expectedSchema,
        new ProtoSchemaConverter(false, 5, true, TimeUnit.MICROS));
  }

  @Test
  public void testProto3ConvertTimestampUnwrappedWithMillis() throws Exception {
    String expectedSchema =
        "message TestProto3.DateTimeMessage {\n" + "  optional int64 timestamp (TIMESTAMP(MILLIS,true)) = 1;\n"
            + "  optional int32 date (DATE) = 2;\n"
            + "  optional int64 time (TIME(NANOS,true)) = 3;\n"
            + "}";

    testConversion(
        TestProto3.DateTimeMessage.class,
        expectedSchema,
        new ProtoSchemaConverter(false, 5, true, TimeUnit.MILLIS));
  }

  @Test
  public void testTimestampUnitIsReadFromConfiguration() {
    Configuration conf = new Configuration();
    ProtoWriteSupport.setUnwrapProtoWrappers(conf, true);
    ProtoWriteSupport.setTimestampUnit(conf, TimeUnit.MICROS);

    MessageType schema = new ProtoSchemaConverter(conf).convert(TestProto3.DateTimeMessage.class);

    assertThat(schema.getType("timestamp").getLogicalTypeAnnotation())
        .isEqualTo(timestampType(true, TimeUnit.MICROS));
  }

  @Test
  public void testTimestampUnitDefaultsToNanos() {
    Configuration conf = new Configuration();
    ProtoWriteSupport.setUnwrapProtoWrappers(conf, true);

    MessageType schema = new ProtoSchemaConverter(conf).convert(TestProto3.DateTimeMessage.class);

    assertThat(schema.getType("timestamp").getLogicalTypeAnnotation())
        .isEqualTo(timestampType(true, TimeUnit.NANOS));
  }

  @Test
  public void testTimestampUnitIsReadFromParquetConfiguration() {
    ParquetConfiguration conf = new PlainParquetConfiguration();
    conf.setBoolean(ProtoWriteSupport.PB_UNWRAP_PROTO_WRAPPERS, true);
    conf.set(ProtoWriteSupport.PB_TIMESTAMP_UNIT, TimeUnit.MILLIS.name());

    MessageType schema = new ProtoSchemaConverter(conf).convert(TestProto3.DateTimeMessage.class);

    assertThat(schema.getType("timestamp").getLogicalTypeAnnotation())
        .isEqualTo(timestampType(true, TimeUnit.MILLIS));
  }

  @Test
  public void testProto3ConvertOneOf() {
    String expectedSchema = JOINER.join(
        "message TestProto3.OneOfTestMessage {",
        "  optional int32 first = 1;",
        "  optional int32 second = 2;",
        "}");

    testConversion(TestProto3.OneOfTestMessage.class, expectedSchema);
  }

  @Test
  public void testProto3ConvertOneOfUnwrapped() {
    String expectedSchema = JOINER.join(
        "message TestProto3.OneOfTestMessage {",
        "  optional int32 first = 1;",
        "  optional int32 second = 2;",
        "}");

    testConversion(TestProto3.OneOfTestMessage.class, expectedSchema, true, true);
    testConversion(TestProto3.OneOfTestMessage.class, expectedSchema, false, true);
  }

  @Test
  public void testProto3ConvertWrappedMessageUnwrapped() throws Exception {
    String expectedSchema = "message TestProto3.WrappedMessage {\n" + "  optional double wrappedDouble = 1;\n"
        + "  optional float wrappedFloat = 2;\n"
        + "  optional int64 wrappedInt64 = 3;\n"
        + "  optional int64 wrappedUInt64 = 4;\n"
        + "  optional int32 wrappedInt32 = 5;\n"
        + "  optional int32 wrappedUInt32 = 6;\n"
        + "  optional boolean wrappedBool = 7;\n"
        + "  optional binary wrappedString (UTF8) = 8;\n"
        + "  optional binary wrappedBytes = 9;\n"
        + "}";

    testConversion(TestProto3.WrappedMessage.class, expectedSchema, false, true);
  }

  @Test
  public void testBinaryTreeRecursion() throws Exception {
    String expectedSchema = JOINER.join(
        "message Trees.BinaryTree {",
        "  optional group value = 1 {",
        "    optional binary type_url (STRING) = 1;",
        "    optional binary value = 2;",
        "  }",
        "  optional group left = 2 {",
        "    optional group value = 1 {",
        "      optional binary type_url (STRING) = 1;",
        "      optional binary value = 2;",
        "    }",
        "    optional binary left = 2;",
        "    optional binary right = 3;",
        "  }",
        "  optional group right = 3 {",
        "    optional group value = 1 {",
        "      optional binary type_url (STRING) = 1;",
        "      optional binary value = 2;",
        "    }",
        "    optional binary left = 2;",
        "    optional binary right = 3;",
        "  }",
        "}");
    testConversion(Trees.BinaryTree.class, expectedSchema, new ProtoSchemaConverter(true, 1, false));
    testConversion(
        Trees.BinaryTree.class,
        TestUtils.readResource("BinaryTree.par"),
        new ProtoSchemaConverter(true, PAR_RECURSION_DEPTH, false));
  }

  @Test
  public void testWideTreeRecursion() throws Exception {
    String expectedSchema = JOINER.join(
        "message Trees.WideTree {",
        "  optional group value = 1 {",
        "    optional binary type_url (STRING) = 1;",
        "    optional binary value = 2;",
        "  }",
        "  optional group children (LIST) = 2 {",
        "    repeated group list {",
        "      optional group element {",
        "        optional group value = 1 {",
        "          optional binary type_url (STRING) = 1;",
        "          optional binary value = 2;",
        "        }",
        "        optional group children (LIST) = 2 {",
        "          repeated group list {",
        "            required binary element;",
        "          }",
        "        }",
        "      }",
        "    }",
        "  }",
        "}");
    testConversion(Trees.WideTree.class, expectedSchema, new ProtoSchemaConverter(true, 1, false));
    testConversion(
        Trees.WideTree.class,
        TestUtils.readResource("WideTree.par"),
        new ProtoSchemaConverter(true, PAR_RECURSION_DEPTH, false));
  }

  @Test
  public void testValueRecursion() throws Exception {
    String expectedSchema = JOINER.join(
        "message google.protobuf.Value {",
        "  optional binary null_value (ENUM) = 1;",
        "  optional double number_value = 2;",
        "  optional binary string_value (STRING) = 3;",
        "  optional boolean bool_value = 4;",
        "  optional group struct_value = 5 {",
        "    optional group fields (MAP) = 1 {",
        "      repeated group key_value {",
        "        required binary key (STRING);",
        "        optional group value {",
        "          optional binary null_value (ENUM) = 1;",
        "          optional double number_value = 2;",
        "          optional binary string_value (STRING) = 3;",
        "          optional boolean bool_value = 4;",
        "          optional group struct_value = 5 {",
        "            optional group fields (MAP) = 1 {",
        "              repeated group key_value {",
        "                required binary key (STRING);",
        "                optional binary value;",
        "              }",
        "            }",
        "          }",
        "          optional group list_value = 6 {",
        "            optional group values (LIST) = 1 {",
        "              repeated group list {",
        "                required binary element;",
        "              }",
        "            }",
        "          }",
        "        }",
        "      }",
        "    }",
        "  }",
        "  optional group list_value = 6 {",
        "    optional group values (LIST) = 1 {",
        "      repeated group list {",
        "        optional group element {",
        "          optional binary null_value (ENUM) = 1;",
        "          optional double number_value = 2;",
        "          optional binary string_value (STRING) = 3;",
        "          optional boolean bool_value = 4;",
        "          optional group struct_value = 5 {",
        "            optional group fields (MAP) = 1 {",
        "              repeated group key_value {",
        "                required binary key (STRING);",
        "                optional binary value;",
        "              }",
        "            }",
        "          }",
        "          optional group list_value = 6 {",
        "            optional group values (LIST) = 1 {",
        "              repeated group list {",
        "                required binary element;",
        "              }",
        "            }",
        "          }",
        "        }",
        "      }",
        "    }",
        "  }",
        "}");
    testConversion(Value.class, expectedSchema, new ProtoSchemaConverter(true, 1, false));
    testConversion(
        Value.class,
        TestUtils.readResource("Value.par"),
        new ProtoSchemaConverter(true, PAR_RECURSION_DEPTH, false));
  }

  @Test
  public void testStructRecursion() throws Exception {
    String expectedSchema = JOINER.join(
        "message google.protobuf.Struct {",
        "  optional group fields (MAP) = 1 {",
        "    repeated group key_value {",
        "      required binary key (STRING);",
        "      optional group value {",
        "        optional binary null_value (ENUM) = 1;",
        "        optional double number_value = 2;",
        "        optional binary string_value (STRING) = 3;",
        "        optional boolean bool_value = 4;",
        "        optional group struct_value = 5 {",
        "          optional group fields (MAP) = 1 {",
        "            repeated group key_value {",
        "              required binary key (STRING);",
        "              optional group value {",
        "                optional binary null_value (ENUM) = 1;",
        "                optional double number_value = 2;",
        "                optional binary string_value (STRING) = 3;",
        "                optional boolean bool_value = 4;",
        "                optional binary struct_value = 5;",
        "                optional group list_value = 6 {",
        "                  optional group values (LIST) = 1 {",
        "                    repeated group list {",
        "                      required binary element;",
        "                    }",
        "                  }",
        "                }",
        "              }",
        "            }",
        "          }",
        "        }",
        "        optional group list_value = 6 {",
        "          optional group values (LIST) = 1 {",
        "            repeated group list {",
        "              optional group element {",
        "                optional binary null_value (ENUM) = 1;",
        "                optional double number_value = 2;",
        "                optional binary string_value (STRING) = 3;",
        "                optional boolean bool_value = 4;",
        "                optional group struct_value = 5 {",
        "                  optional group fields (MAP) = 1 {",
        "                    repeated group key_value {",
        "                      required binary key (STRING);",
        "                      optional binary value;",
        "                    }",
        "                  }",
        "                }",
        "                optional group list_value = 6 {",
        "                  optional group values (LIST) = 1 {",
        "                    repeated group list {",
        "                      required binary element;",
        "                    }",
        "                  }",
        "                }",
        "              }",
        "            }",
        "          }",
        "        }",
        "      }",
        "    }",
        "  }",
        "}");
    testConversion(Struct.class, expectedSchema, new ProtoSchemaConverter(true, 1, false));
    testConversion(
        Struct.class,
        TestUtils.readResource("Struct.par"),
        new ProtoSchemaConverter(true, PAR_RECURSION_DEPTH, false));
  }

  @Test
  public void testEmptyMessageFields() throws Exception {
    String expectedSchema = JOINER.join(
        "message Trees.StubBox {",
        "  optional binary stub = 1;",
        "  optional group stubs (LIST) = 2 {",
        "    repeated group list {",
        "      required binary element;",
        "    }",
        "  }",
        "  optional group stub_map (MAP) = 3 {",
        "    repeated group key_value {",
        "      required binary key (STRING);",
        "      optional binary value;",
        "    }",
        "  }",
        "  optional binary name (STRING) = 4;",
        "}");
    testConversion(Trees.StubBox.class, expectedSchema, new ProtoSchemaConverter(true, 5, false));
  }

  @Test
  public void testDeepRecursion() {
    // The general idea is to test the fanout of the schema.
    // TODO: figured out closed forms of the binary tree and struct series.
    long expectedBinaryTreeSize = 4;
    long expectedStructSize = 7;
    for (int i = 0; i < 10; ++i) {
      MessageType deepSchema = new ProtoSchemaConverter(true, i, false).convert(Trees.WideTree.class);
      // 3, 5, 7, 9, 11, 13, 15, 17, 19, 21
      assertThat(deepSchema.getPaths()).hasSize(2 * i + 3);

      deepSchema = new ProtoSchemaConverter(true, i, false).convert(Trees.BinaryTree.class);
      // 4, 10, 22, 46, 94, 190, 382, 766, 1534, 3070
      assertThat(deepSchema.getPaths()).hasSize((int) expectedBinaryTreeSize);
      expectedBinaryTreeSize = 2 * expectedBinaryTreeSize + 2;

      deepSchema = new ProtoSchemaConverter(true, i, false).convert(Struct.class);
      // 7, 19, 43, 91, 187, 379, 763, 1531, 3067, 6139
      assertThat(deepSchema.getPaths()).hasSize((int) expectedStructSize);
      expectedStructSize = 2 * expectedStructSize + 5;
    }
  }
}
