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
import static org.apache.parquet.schema.LogicalTypeAnnotation.dateType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.enumType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.mapType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timeType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

import com.google.common.collect.ImmutableSetMultimap;
import com.google.protobuf.BoolValue;
import com.google.protobuf.BytesValue;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor.JavaType;
import com.google.protobuf.DoubleValue;
import com.google.protobuf.FloatValue;
import com.google.protobuf.Int32Value;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UInt32Value;
import com.google.protobuf.UInt64Value;
import com.google.type.Date;
import com.google.type.TimeOfDay;
import com.twitter.elephantbird.util.Protobufs;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.conf.HadoopParquetConfiguration;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.apache.parquet.schema.Types.Builder;
import org.apache.parquet.schema.Types.GroupBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Converts a Protocol Buffer Descriptor into a Parquet schema.
 * <p>
 * Message fields normally become Parquet groups. Two kinds of message fields cannot, and are
 * instead terminated as an unannotated {@code BINARY} column holding the serialized proto message
 * (keeping the field's repetition, or sitting inside the usual LIST/MAP wrappers):
 * <ul>
 *   <li>fields of an <em>empty</em> message type, because Parquet forbids empty groups; the value is
 *       zero bytes when the field is set and {@code null} when it is not, so presence still
 *       round-trips;</li>
 *   <li>recursive fields nested deeper than {@code maxRecursion}.</li>
 * </ul>
 * Readers unaware of protobuf see opaque bytes. {@code ProtoParquetReader} parses them back into the
 * message using the generated class it resolves from the {@code parquet.proto.class} footer key (or
 * the class configured for reading). Since the column type follows
 * the proto schema at write time, an empty message type that later gains fields (or a changed
 * {@code maxRecursion}) produces a group where older files hold {@code BINARY}, like any other
 * field whose type changed. See the parquet-protobuf README for details.
 */
public class ProtoSchemaConverter {

  private static final Logger LOG = LoggerFactory.getLogger(ProtoSchemaConverter.class);
  public static final String PB_MAX_RECURSION = "parquet.proto.maxRecursion";
  static final int DEFAULT_MAX_RECURSION = 5;

  private final boolean parquetSpecsCompliant;
  private final boolean unwrapProtoWrappers;
  private final TimeUnit timestampUnit;
  // TODO: use proto custom options to override per field.
  private final int maxRecursion;

  /**
   * Instantiate a schema converter to get the parquet schema corresponding to protobuf classes.
   * Returns instances that are not parquetSpecsCompliant with a maxRecursion of 5.
   */
  public ProtoSchemaConverter() {
    this(false);
  }

  /**
   * Instantiate a schema converter to get the parquet schema corresponding to protobuf classes.
   * Returns instances limited to 5 levels of recursion depth.
   *
   * @param parquetSpecsCompliant If set to false, the parquet schema generated will be using the old
   *                              schema style (prior to PARQUET-968) to provide backward-compatibility
   *                              but which does not use LIST and MAP wrappers around collections as required
   *                              by the parquet specifications. If set to true, specs compliant schemas are used.
   */
  public ProtoSchemaConverter(boolean parquetSpecsCompliant) {
    this(parquetSpecsCompliant, DEFAULT_MAX_RECURSION, false);
  }

  /**
   * Instantiate a schema converter to get the parquet schema corresponding to protobuf classes.
   * Returns instances that are not specs compliant and limited to 5 levels of recursion depth.
   *
   * @param config Hadoop configuration object to parse parquetSpecsCompliant and maxRecursion settings.
   */
  public ProtoSchemaConverter(Configuration config) {
    this(new HadoopParquetConfiguration(config));
  }

  /**
   * Instantiate a schema converter to get the parquet schema corresponding to protobuf classes.
   * Returns instances that are not specs compliant and limited to 5 levels of recursion depth.
   *
   * @param config Parquet configuration object to parse parquetSpecsCompliant and maxRecursion settings.
   */
  public ProtoSchemaConverter(ParquetConfiguration config) {
    this.parquetSpecsCompliant = config.getBoolean(ProtoWriteSupport.PB_SPECS_COMPLIANT_WRITE, false);
    this.maxRecursion = config.getInt(PB_MAX_RECURSION, DEFAULT_MAX_RECURSION);
    boolean unwrap = config.getBoolean(ProtoWriteSupport.PB_UNWRAP_PROTO_WRAPPERS, false);
    this.unwrapProtoWrappers = unwrap;
    this.timestampUnit = unwrap
        ? ProtoWriteSupport.parseTimestampUnit(config.get(ProtoWriteSupport.PB_TIMESTAMP_UNIT))
        : TimeUnit.NANOS;
  }

  /**
   * Instantiate a schema converter to get the parquet schema corresponding to protobuf classes.
   *
   * @param parquetSpecsCompliant If set to false, the parquet schema generated will be using the old
   *                              schema style (prior to PARQUET-968) to provide backward-compatibility
   *                              but which does not use LIST and MAP wrappers around collections as required
   *                              by the parquet specifications. If set to true, specs compliant schemas are used.
   * @param maxRecursion          The maximum recursion depth messages are allowed to go before terminating as
   *                              bytes instead of their actual schema.
   */
  public ProtoSchemaConverter(boolean parquetSpecsCompliant, int maxRecursion) {
    this(parquetSpecsCompliant, maxRecursion, false);
  }

  /**
   * Instantiate a schema converter to get the parquet schema corresponding to protobuf classes.
   *
   * @param parquetSpecsCompliant If set to false, the parquet schema generated will be using the old
   *                              schema style (prior to PARQUET-968) to provide backward-compatibility
   *                              but which does not use LIST and MAP wrappers around collections as required
   *                              by the parquet specifications. If set to true, specs compliant schemas are used.
   * @param maxRecursion          The maximum recursion depth messages are allowed to go before terminating as
   *                              bytes instead of their actual schema.
   * @param unwrapProtoWrappers   If set to true, unwrap common Proto wrappers like Timestamp and DoubleValue
   *                              with corresponding OPTIONAL logical annotations. Primitive types become REQUIRED,
   *                              except oneof members, which remain optional because only one can be set.
   */
  public ProtoSchemaConverter(boolean parquetSpecsCompliant, int maxRecursion, boolean unwrapProtoWrappers) {
    this(parquetSpecsCompliant, maxRecursion, unwrapProtoWrappers, TimeUnit.NANOS);
  }

  /**
   * Instantiate a schema converter with an explicit precision for unwrapped {@link Timestamp} fields.
   *
   * @param parquetSpecsCompliant If set to false, the parquet schema generated will be using the old
   *                              schema style (prior to PARQUET-968) to provide backward-compatibility
   *                              but which does not use LIST and MAP wrappers around collections as required
   *                              by the parquet specifications. If set to true, specs compliant schemas are used.
   * @param maxRecursion          The maximum recursion depth messages are allowed to go before terminating as
   *                              bytes instead of their actual schema.
   * @param unwrapProtoWrappers   If set to true, unwrap common Proto wrappers like Timestamp and DoubleValue
   *                              with corresponding OPTIONAL logical annotations. Primitive types become REQUIRED,
   *                              except oneof members, which remain optional because only one can be set.
   * @param timestampUnit         Logical type unit of unwrapped Timestamp columns.
   */
  public ProtoSchemaConverter(
      boolean parquetSpecsCompliant, int maxRecursion, boolean unwrapProtoWrappers, TimeUnit timestampUnit) {
    this.parquetSpecsCompliant = parquetSpecsCompliant;
    this.maxRecursion = maxRecursion;
    this.unwrapProtoWrappers = unwrapProtoWrappers;
    this.timestampUnit = timestampUnit;
  }

  /**
   * Sets the maximum recursion depth for recursive schemas.
   *
   * @param config       The hadoop configuration to be updated.
   * @param maxRecursion The maximum recursion depth messages are allowed to go before terminating as
   *                     bytes instead of their actual schema.
   */
  public static void setMaxRecursion(Configuration config, int maxRecursion) {
    config.setInt(PB_MAX_RECURSION, maxRecursion);
  }

  /**
   * Converts a given protobuf message descriptor to a parquet schema.
   *
   * @param descriptor The protobuf message descriptor to convert.
   * @return The parquet schema encoded as a MessageType.
   */
  public MessageType convert(Descriptors.Descriptor descriptor) {
    // Remember classes seen with depths to avoid cycles.
    int depth = 0;
    ImmutableSetMultimap<String, Integer> seen = ImmutableSetMultimap.of(descriptor.getFullName(), depth);
    LOG.trace("convert:\n{}", descriptor.toProto());
    MessageType messageType = convertFields(Types.buildMessage(), descriptor.getFields(), seen, depth)
        .named(descriptor.getFullName());
    LOG.debug("Converter info:\n{}\n  was converted to:\n{}", descriptor.toProto(), messageType);
    return messageType;
  }

  /**
   * Converts a given protobuf message class to a parquet schema.
   *
   * @param protobufClass The protobuf message class (e.g. MyMessage.class) to convert.
   * @return The parquet schema encoded as a MessageType.
   */
  public MessageType convert(Class<? extends Message> protobufClass) {
    LOG.debug("Converting protocol buffer class \"{}\" to parquet schema", protobufClass);
    Descriptors.Descriptor descriptor = Protobufs.getMessageDescriptor(protobufClass);
    return convert(descriptor);
  }

  /* Iterates over list of fields. **/
  private <T> GroupBuilder<T> convertFields(
      GroupBuilder<T> groupBuilder,
      List<FieldDescriptor> fieldDescriptors,
      ImmutableSetMultimap<String, Integer> seen,
      int depth) {
    for (FieldDescriptor fieldDescriptor : fieldDescriptors) {
      groupBuilder = addField(fieldDescriptor, groupBuilder, seen, depth)
          .id(fieldDescriptor.getNumber())
          .named(fieldDescriptor.getName());
    }
    return groupBuilder;
  }

  private static Type.Repetition getRepetition(FieldDescriptor descriptor) {
    if (descriptor.isRequired()) {
      return Type.Repetition.REQUIRED;
    } else if (descriptor.isRepeated()) {
      return Type.Repetition.REPEATED;
    } else {
      return Type.Repetition.OPTIONAL;
    }
  }

  private <T> Builder<? extends Builder<?, GroupBuilder<T>>, GroupBuilder<T>> addField(
      FieldDescriptor descriptor,
      final GroupBuilder<T> builder,
      ImmutableSetMultimap<String, Integer> seen,
      int depth) {
    if (descriptor.getJavaType() == JavaType.MESSAGE) {
      if (unwrapProtoWrappers) {
        Descriptor messageType = descriptor.getMessageType();
        if (messageType.equals(Timestamp.getDescriptor())) {
          return builder.primitive(INT64, getRepetition(descriptor)).as(timestampType(true, timestampUnit));
        }
        if (messageType.equals(Date.getDescriptor())) {
          return builder.primitive(INT32, getRepetition(descriptor)).as(dateType());
        }
        if (messageType.equals(TimeOfDay.getDescriptor())) {
          return builder.primitive(INT64, getRepetition(descriptor)).as(timeType(true, TimeUnit.NANOS));
        }
        if (messageType.equals(DoubleValue.getDescriptor())) {
          return builder.primitive(DOUBLE, getRepetition(descriptor));
        }
        if (messageType.equals(StringValue.getDescriptor())) {
          return builder.primitive(BINARY, getRepetition(descriptor)).as(stringType());
        }
        if (messageType.equals(BoolValue.getDescriptor())) {
          return builder.primitive(BOOLEAN, getRepetition(descriptor));
        }
        if (messageType.equals(FloatValue.getDescriptor())) {
          return builder.primitive(FLOAT, getRepetition(descriptor));
        }
        if (messageType.equals(Int64Value.getDescriptor())) {
          return builder.primitive(INT64, getRepetition(descriptor));
        }
        if (messageType.equals(UInt64Value.getDescriptor())) {
          return builder.primitive(INT64, getRepetition(descriptor));
        }
        if (messageType.equals(Int32Value.getDescriptor())) {
          return builder.primitive(INT32, getRepetition(descriptor));
        }
        if (messageType.equals(UInt32Value.getDescriptor())) {
          return builder.primitive(INT32, getRepetition(descriptor));
        }
        if (messageType.equals(BytesValue.getDescriptor())) {
          return builder.primitive(BINARY, getRepetition(descriptor));
        }
      }

      return addMessageField(descriptor, builder, seen, depth);
    }

    ParquetType parquetType = getParquetType(descriptor);
    if (descriptor.isRepeated() && parquetSpecsCompliant) {
      // the old schema style did not include the LIST wrapper around repeated fields
      return addRepeatedPrimitive(parquetType.primitiveType, parquetType.logicalTypeAnnotation, builder);
    }
    // Unwrap mode marks scalars REQUIRED (an unwrapped wrapper value is always present),
    // but oneof members must stay optional: at most one alternative is written.
    Repetition repetition = unwrapProtoWrappers && descriptor.getContainingOneof() == null
        ? Repetition.REQUIRED
        : getRepetition(descriptor);
    return builder.primitive(parquetType.primitiveType, repetition).as(parquetType.logicalTypeAnnotation);
  }

  private static <T> Builder<? extends Builder<?, GroupBuilder<T>>, GroupBuilder<T>> addRepeatedPrimitive(
      PrimitiveTypeName primitiveType,
      LogicalTypeAnnotation logicalTypeAnnotation,
      final GroupBuilder<T> builder) {
    return builder.group(Type.Repetition.OPTIONAL)
        .as(listType())
        .group(Type.Repetition.REPEATED)
        .primitive(primitiveType, Type.Repetition.REQUIRED)
        .as(logicalTypeAnnotation)
        .named("element")
        .named("list");
  }

  private <T> GroupBuilder<GroupBuilder<T>> addRepeatedMessage(
      FieldDescriptor descriptor,
      GroupBuilder<T> builder,
      ImmutableSetMultimap<String, Integer> seen,
      int depth) {
    GroupBuilder<GroupBuilder<GroupBuilder<GroupBuilder<T>>>> result = builder.group(Type.Repetition.OPTIONAL)
        .as(listType())
        .group(Type.Repetition.REPEATED)
        .group(Type.Repetition.OPTIONAL);

    convertFields(result, descriptor.getMessageType().getFields(), seen, depth);

    return result.named("element").named("list");
  }

  private <T> Builder<? extends Builder<?, GroupBuilder<T>>, GroupBuilder<T>> addMessageField(
      FieldDescriptor descriptor,
      final GroupBuilder<T> builder,
      ImmutableSetMultimap<String, Integer> seen,
      int depth) {
    // Terminate with proto bytes anything a static parquet schema cannot represent - recursion
    // beyond maxRecursion and empty message types (parquet forbids empty groups) - preserving the
    // field's repetition so the write path (Array/Repeated/MapWriter) still matches the schema.
    depth += 1;
    String typeName = getInnerTypeName(descriptor);
    LOG.trace("addMessageField: {} type: {} depth: {}", descriptor.getFullName(), typeName, depth);

    if (descriptor.isMapField() && parquetSpecsCompliant) {
      // the old schema style did not include the MAP wrapper around map groups.
      // The MAP structure is always preserved; a recursive or empty value type is truncated to
      // proto bytes by the check below when addMapField recurses into the value field.
      return addMapField(descriptor, builder, seen, depth);
    }

    boolean emptyMessage = descriptor.getMessageType().getFields().isEmpty();
    if (emptyMessage || (typeName != null && seen.get(typeName).size() > maxRecursion)) {
      if (descriptor.isRepeated() && parquetSpecsCompliant) {
        // LIST-wrap the truncated bytes the same way any repeated primitive is wrapped
        return addRepeatedPrimitive(BINARY, null, builder);
      }
      // optional, required, or repeated in the old schema style
      return builder.primitive(BINARY, getRepetition(descriptor)).as((LogicalTypeAnnotation) null);
    }

    seen = ImmutableSetMultimap.<String, Integer>builder()
        .putAll(seen)
        .put(typeName, depth)
        .build();

    if (descriptor.isRepeated() && parquetSpecsCompliant) {
      // the old schema style did not include the LIST wrapper around repeated messages
      return addRepeatedMessage(descriptor, builder, seen, depth);
    }

    // Plain message.
    GroupBuilder<GroupBuilder<T>> group = builder.group(getRepetition(descriptor));
    convertFields(group, descriptor.getMessageType().getFields(), seen, depth);
    return group;
  }

  @Nullable private String getInnerTypeName(FieldDescriptor descriptor) {
    if (descriptor.isMapField() && parquetSpecsCompliant) {
      descriptor = descriptor.getMessageType().getFields().get(1);
    }
    if (descriptor.getJavaType() != JavaType.MESSAGE) {
      LOG.trace("getInnerTypeName: {} => primitive", descriptor.getFullName());
      return null;
    }
    String name = descriptor.getMessageType().getFullName();
    LOG.trace("getInnerTypeName: {} => {}", descriptor.getFullName(), name);
    return name;
  }

  private <T> GroupBuilder<GroupBuilder<T>> addMapField(
      FieldDescriptor descriptor,
      final GroupBuilder<T> builder,
      ImmutableSetMultimap<String, Integer> seen,
      int depth) {
    List<FieldDescriptor> fields = descriptor.getMessageType().getFields();
    if (fields.size() != 2) {
      throw new UnsupportedOperationException("Expected two fields for the map (key/value), but got: " + fields);
    }

    ParquetType mapKeyParquetType = getParquetType(fields.get(0));

    GroupBuilder<GroupBuilder<GroupBuilder<T>>> group = builder.group(Type.Repetition.OPTIONAL)
        .as(mapType()) // only optional maps are allowed in Proto3
        .group(Type.Repetition.REPEATED) // key_value wrapper
        .primitive(mapKeyParquetType.primitiveType, Type.Repetition.REQUIRED)
        .as(mapKeyParquetType.logicalTypeAnnotation)
        .named("key");

    return addField(fields.get(1), group, seen, depth).named("value").named("key_value");
  }

  private static ParquetType getParquetType(FieldDescriptor fieldDescriptor) {
    JavaType javaType = fieldDescriptor.getJavaType();
    switch (javaType) {
      case INT:
        return ParquetType.of(INT32);
      case LONG:
        return ParquetType.of(INT64);
      case DOUBLE:
        return ParquetType.of(DOUBLE);
      case BOOLEAN:
        return ParquetType.of(BOOLEAN);
      case FLOAT:
        return ParquetType.of(FLOAT);
      case STRING:
        return ParquetType.of(BINARY, stringType());
      case ENUM:
        return ParquetType.of(BINARY, enumType());
      case BYTE_STRING:
        return ParquetType.of(BINARY);
      default:
        throw new UnsupportedOperationException("Cannot convert Protocol Buffer: unknown type " + javaType);
    }
  }

  private static class ParquetType {
    PrimitiveTypeName primitiveType;
    LogicalTypeAnnotation logicalTypeAnnotation;

    private ParquetType(PrimitiveTypeName primitiveType, LogicalTypeAnnotation logicalTypeAnnotation) {
      this.primitiveType = primitiveType;
      this.logicalTypeAnnotation = logicalTypeAnnotation;
    }

    public static ParquetType of(PrimitiveTypeName primitiveType, LogicalTypeAnnotation logicalTypeAnnotation) {
      return new ParquetType(primitiveType, logicalTypeAnnotation);
    }

    public static ParquetType of(PrimitiveTypeName primitiveType) {
      return of(primitiveType, null);
    }
  }
}
