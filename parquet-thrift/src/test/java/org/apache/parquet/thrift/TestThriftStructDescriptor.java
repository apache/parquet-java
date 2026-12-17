/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.parquet.thrift;

import static org.apache.parquet.thrift.struct.ThriftField.Requirement.DEFAULT;
import static org.apache.parquet.thrift.struct.ThriftField.Requirement.OPTIONAL;
import static org.apache.parquet.thrift.struct.ThriftField.Requirement.REQUIRED;
import static org.apache.parquet.thrift.struct.ThriftType.StructType.StructOrUnionType.STRUCT;
import static org.apache.parquet.thrift.struct.ThriftType.StructType.StructOrUnionType.UNION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import org.apache.parquet.thrift.struct.ThriftField;
import org.apache.parquet.thrift.struct.ThriftField.Requirement;
import org.apache.parquet.thrift.struct.ThriftType;
import org.apache.parquet.thrift.struct.ThriftType.EnumType;
import org.apache.parquet.thrift.struct.ThriftType.EnumValue;
import org.apache.parquet.thrift.struct.ThriftType.I32Type;
import org.apache.parquet.thrift.struct.ThriftType.ListType;
import org.apache.parquet.thrift.struct.ThriftType.MapType;
import org.apache.parquet.thrift.struct.ThriftType.StringType;
import org.apache.parquet.thrift.struct.ThriftType.StructType;
import org.apache.parquet.thrift.struct.ThriftType.UUIDType;
import org.apache.parquet.thrift.struct.ThriftTypeID;
import org.apache.parquet.thrift.test.binary.EnumFixture;
import org.apache.parquet.thrift.test.binary.RecursiveStruct;
import org.apache.parquet.thrift.test.binary.StringAndBinary;
import org.apache.parquet.thrift.test.binary.UUIDFixture;
import org.apache.parquet.thrift.test.compat.UnionV1;
import org.apache.parquet.thrift.test.containers.TestBinaryInListMap;
import org.apache.parquet.thrift.test.containers.TestStructInMap;
import org.apache.thrift.protocol.TType;
import org.junit.jupiter.api.Test;

class TestThriftStructDescriptor {
  @Test
  void structWithMapAndTypedefHasExpectedDescriptorJson() {
    StructType name = struct(
        field("first_name", 1, DEFAULT, new StringType()), field("last_name", 2, DEFAULT, new StringType()));
    EnumType phones = new EnumType(
        Arrays.asList(new EnumValue(0, "MOBILE"), new EnumValue(1, "HOME"), new EnumValue(2, "WORK")));
    StructType person = struct(
        field("name", 1, DEFAULT, name),
        field(
            "phones",
            2,
            DEFAULT,
            new MapType(
                field("phones_map_key", 1, DEFAULT, phones),
                field("phones_map_value", 1, DEFAULT, new StringType()))));
    StructType expected = struct(
        field("name", 1, DEFAULT, new StringType()),
        field(
            "names",
            2,
            DEFAULT,
            new MapType(
                field("names_map_key", 1, DEFAULT, new StringType()),
                field("names_map_value", 1, DEFAULT, person))),
        field(
            "name_to_id",
            3,
            DEFAULT,
            new MapType(
                field("name_to_id_map_key", 1, DEFAULT, new StringType()),
                field("name_to_id_map_value", 1, DEFAULT, new I32Type()))));
    assertThat(ThriftSchemaConverter.toStructType(TestStructInMap.class).toJSON())
        .isEqualTo(expected.toJSON());
  }

  @Test
  void topLevelBinaryIsMarkedBinary() {
    StringType binary = new StringType();
    binary.setBinary(true);
    StructType expected = struct(field("s", 1, REQUIRED, new StringType()), field("b", 2, REQUIRED, binary));
    assertThat(ThriftSchemaConverter.toStructType(StringAndBinary.class).toJSON())
        .isEqualTo(expected.toJSON());
  }

  @Test
  void nestedBinaryRetainsLegacyStringFlag() {
    StructType expected = struct(
        field("count", 1, DEFAULT, new I32Type()),
        field(
            "binaryBlobs",
            2,
            DEFAULT,
            new ListType(field(
                "binaryBlobs_list_elem",
                1,
                DEFAULT,
                new MapType(
                    field("binaryBlobs_list_elem_map_key", 1, DEFAULT, new StringType()),
                    field("binaryBlobs_list_elem_map_value", 1, DEFAULT, new StringType()))))));
    assertThat(ThriftSchemaConverter.toStructType(TestBinaryInListMap.class).toJSON())
        .isEqualTo(expected.toJSON());
  }

  @Test
  void enumValuesPreserveDeclarationOrder() {
    EnumType values = new EnumType(
        Arrays.asList(new EnumValue(3, "THIRD"), new EnumValue(1, "FIRST"), new EnumValue(2, "SECOND")));
    StructType expected = struct(field("value", 1, OPTIONAL, values));
    assertThat(ThriftSchemaConverter.toStructType(EnumFixture.class).toJSON())
        .isEqualTo(expected.toJSON());
  }

  @Test
  void unionIsMarkedAsUnion() {
    StructType actual = ThriftSchemaConverter.toStructType(UnionV1.class);
    assertThat(actual.getStructOrUnionType()).isEqualTo(UNION);
  }

  @Test
  void uuidAndEnumHaveDistinctTypeIds() {
    assertThat(ThriftTypeID.fromByte(TType.ENUM)).isEqualTo(ThriftTypeID.ENUM);
    assertThat(ThriftTypeID.fromByte(TType.UUID)).isEqualTo(ThriftTypeID.UUID);
    StructType expected = struct(field("value", 1, OPTIONAL, new UUIDType()));
    assertThat(ThriftSchemaConverter.toStructType(UUIDFixture.class).toJSON())
        .isEqualTo(expected.toJSON());
  }

  @Test
  void recursiveDescriptorsAreCachedBeforeTheirFieldsAreBuilt() {
    ThriftStructDescriptor descriptor = ThriftStructDescriptor.getInstance(RecursiveStruct.class);
    assertThat(descriptor.getFields()).hasSize(1);
    assertThat(descriptor.getFields().get(0).gettStructDescriptor()).isSameAs(descriptor);
    assertThat(ThriftStructDescriptor.getInstance(RecursiveStruct.class)).isSameAs(descriptor);
    assertThatThrownBy(() -> descriptor.getFields().clear()).isInstanceOf(UnsupportedOperationException.class);
  }

  private static StructType struct(ThriftField... fields) {
    return new StructType(Arrays.asList(fields), STRUCT);
  }

  private static ThriftField field(String name, int id, Requirement requirement, ThriftType type) {
    return new ThriftField(name, (short) id, requirement, type);
  }
}
