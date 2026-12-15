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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/** Reflection utilities adapted from Elephant-bird's Protobufs. */
final class ProtoUtils {
  private ProtoUtils() {}

  static Class<? extends Message> getProtobufClass(String protoClassName) {
    try {
      return Class.forName(protoClassName).asSubclass(Message.class);
    } catch (ClassNotFoundException e) {
      // A canonical name uses '.' rather than '$' for the inner class.
      int separator = protoClassName.lastIndexOf('.');
      if (separator < 0) {
        throw new IllegalArgumentException(e);
      }
      String outerClassName = protoClassName.substring(0, separator);
      String innerClassName = protoClassName.substring(separator + 1);
      try {
        Class<?> outerClass = Class.forName(outerClassName);
        for (Class<?> innerClass : outerClass.getDeclaredClasses()) {
          if (innerClass.getSimpleName().equals(innerClassName)) {
            return innerClass.asSubclass(Message.class);
          }
        }
      } catch (ClassNotFoundException outerNotFound) {
        throw new IllegalArgumentException(outerNotFound);
      }
      throw new IllegalArgumentException("Could not find protobuf class " + protoClassName);
    }
  }

  static Message.Builder getMessageBuilder(Class<? extends Message> protoClass) {
    try {
      return (Message.Builder) protoClass.getMethod("newBuilder").invoke(null);
    } catch (ReflectiveOperationException e) {
      throw new IllegalArgumentException(e);
    }
  }

  static Descriptor getMessageDescriptor(Class<? extends Message> protoClass) {
    try {
      return (Descriptor) protoClass.getMethod("getDescriptor").invoke(null);
    } catch (ReflectiveOperationException e) {
      throw new IllegalArgumentException(e);
    }
  }
}
