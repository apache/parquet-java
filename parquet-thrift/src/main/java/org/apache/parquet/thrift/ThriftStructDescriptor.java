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

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.thrift.TBase;
import org.apache.thrift.TEnum;
import org.apache.thrift.TFieldIdEnum;
import org.apache.thrift.meta_data.FieldMetaData;
import org.apache.thrift.protocol.TType;

/** Metadata needed to convert a Thrift struct, adapted from Elephant-bird's TStructDescriptor. */
final class ThriftStructDescriptor {
  private static final Map<Class<?>, ThriftStructDescriptor> STRUCTS = new HashMap<>();

  private final Class<? extends TBase<?, ?>> thriftClass;
  private List<Field> fields;

  private ThriftStructDescriptor(Class<? extends TBase<?, ?>> thriftClass) {
    this.thriftClass = thriftClass;
  }

  static ThriftStructDescriptor getInstance(Class<? extends TBase<?, ?>> thriftClass) {
    synchronized (STRUCTS) {
      ThriftStructDescriptor descriptor = STRUCTS.get(thriftClass);
      if (descriptor == null) {
        descriptor = new ThriftStructDescriptor(thriftClass);
        // Publish before traversing fields so recursive struct references terminate.
        STRUCTS.put(thriftClass, descriptor);
        try {
          descriptor.build();
        } catch (RuntimeException e) {
          // Do not cache a descriptor whose fields could not be resolved.
          STRUCTS.remove(thriftClass);
          throw e;
        }
      }
      return descriptor;
    }
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private void build() {
    Map<? extends TFieldIdEnum, FieldMetaData> metadata = FieldMetaData.getStructMetaDataMap((Class) thriftClass);
    List<Field> result = new ArrayList<>(metadata.size());
    for (Map.Entry<? extends TFieldIdEnum, FieldMetaData> entry : metadata.entrySet()) {
      String name = entry.getKey().getFieldName();
      result.add(new Field(entry.getKey(), entry.getValue(), name, getFieldType(thriftClass, name)));
    }
    fields = Collections.unmodifiableList(result);
  }

  Class<? extends TBase<?, ?>> getThriftClass() {
    return thriftClass;
  }

  List<Field> getFields() {
    return fields;
  }

  private static Type getFieldType(Class<?> containingClass, String fieldName) {
    String suffix = fieldName.substring(0, 1).toUpperCase(Locale.ROOT) + fieldName.substring(1);
    for (String prefix : new String[] {"get", "is"}) {
      try {
        return containingClass.getDeclaredMethod(prefix + suffix).getGenericReturnType();
      } catch (NoSuchMethodException e) {
        // Try the other accessor prefix.
      }
    }
    throw new RuntimeException("could not find type for " + fieldName + " in " + containingClass);
  }

  static final class Field {
    private final FieldMetaData fieldMetaData;
    private final short id;
    private final String name;
    private final byte type;
    private Field listElemField;
    private Field setElemField;
    private Field mapKeyField;
    private Field mapValueField;
    private List<TEnum> enumValues;
    private ThriftStructDescriptor structDescriptor;

    @SuppressWarnings("unchecked")
    private Field(TFieldIdEnum fieldId, FieldMetaData fieldMetaData, String name, Type javaType) {
      this.fieldMetaData = fieldMetaData;
      this.id = fieldId == null ? 1 : fieldId.getThriftFieldId();
      this.name = name;
      this.type = getTTypeFromJavaType(javaType);
      Type[] args = javaType instanceof ParameterizedType
          ? ((ParameterizedType) javaType).getActualTypeArguments()
          : new Type[0];
      Type first = args.length > 0 ? args[0] : null;
      Type second = args.length > 1 ? args[1] : null;
      switch (type) {
        case TType.LIST:
          listElemField = new Field(null, null, name + "_list_elem", first);
          break;
        case TType.SET:
          setElemField = new Field(null, null, name + "_set_elem", first);
          break;
        case TType.MAP:
          mapKeyField = new Field(null, null, name + "_map_key", first);
          mapValueField = new Field(null, null, name + "_map_value", second);
          break;
        case TType.ENUM:
          TEnum[] constants = ((Class<? extends TEnum>) javaType).getEnumConstants();
          // The original ImmutableMap builders rejected duplicate names and ids.
          Set<String> names = new HashSet<>();
          Set<Integer> ids = new HashSet<>();
          for (TEnum constant : constants) {
            if (!names.add(constant.toString()) || !ids.add(constant.getValue())) {
              throw new IllegalArgumentException("Duplicate enum name or value: " + constant);
            }
          }
          enumValues = Collections.unmodifiableList(Arrays.asList(constants));
          break;
        case TType.STRUCT:
          structDescriptor = getInstance((Class<? extends TBase<?, ?>>) javaType);
          break;
        default:
          break;
      }
    }

    FieldMetaData getFieldMetaData() {
      return fieldMetaData;
    }

    short getId() {
      return id;
    }

    String getName() {
      return name;
    }

    byte getType() {
      return type;
    }

    Field getListElemField() {
      return listElemField;
    }

    Field getSetElemField() {
      return setElemField;
    }

    Field getMapKeyField() {
      return mapKeyField;
    }

    Field getMapValueField() {
      return mapValueField;
    }

    boolean isEnum() {
      return enumValues != null;
    }

    Collection<TEnum> getEnumValues() {
      return enumValues;
    }

    ThriftStructDescriptor gettStructDescriptor() {
      return structDescriptor;
    }
  }

  private static byte getTTypeFromJavaType(Type javaType) {
    if (javaType == Boolean.TYPE || javaType == Boolean.class) return TType.BOOL;
    if (javaType == Byte.TYPE || javaType == Byte.class) return TType.BYTE;
    if (javaType == Short.TYPE || javaType == Short.class) return TType.I16;
    if (javaType == Integer.TYPE || javaType == Integer.class) return TType.I32;
    if (javaType == Long.TYPE || javaType == Long.class) return TType.I64;
    if (javaType == Double.TYPE || javaType == Double.class) return TType.DOUBLE;
    if (javaType == String.class || javaType == byte[].class) return TType.STRING;
    if (javaType == Void.class) return TType.VOID;
    if (javaType == UUID.class) return TType.UUID;
    if (javaType instanceof Class) {
      Class<?> klass = (Class<?>) javaType;
      if (TEnum.class.isAssignableFrom(klass)) return TType.ENUM;
      if (ByteBuffer.class.isAssignableFrom(klass)) return TType.STRING;
      if (TBase.class.isAssignableFrom(klass)) return TType.STRUCT;
    }
    if (javaType instanceof ParameterizedType) {
      Class<?> klass = (Class<?>) ((ParameterizedType) javaType).getRawType();
      if (Map.class.isAssignableFrom(klass)) return TType.MAP;
      if (Set.class.isAssignableFrom(klass)) return TType.SET;
      if (List.class.isAssignableFrom(klass)) return TType.LIST;
    }
    throw new IllegalArgumentException("cannot convert java type '" + javaType + "'  to thrift type");
  }
}
