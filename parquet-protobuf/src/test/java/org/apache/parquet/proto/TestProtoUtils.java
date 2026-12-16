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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import java.lang.reflect.InvocationTargetException;
import org.apache.parquet.proto.test.TestProtobuf;
import org.junit.jupiter.api.Test;

class TestProtoUtils {

  @Test
  void resolvesBinaryClassName() {
    assertThat(ProtoUtils.getProtobufClass(TestProtobuf.InnerMessage.class.getName()))
        .isEqualTo(TestProtobuf.InnerMessage.class);
  }

  @Test
  void resolvesCanonicalClassName() {
    assertThat(ProtoUtils.getProtobufClass(TestProtobuf.InnerMessage.class.getCanonicalName()))
        .isEqualTo(TestProtobuf.InnerMessage.class);
  }

  @Test
  void createsMessageBuilder() {
    assertThat(ProtoUtils.getMessageBuilder(TestProtobuf.InnerMessage.class))
        .isInstanceOf(TestProtobuf.InnerMessage.Builder.class);
  }

  @Test
  void getsMessageDescriptor() {
    assertThat(ProtoUtils.getMessageDescriptor(TestProtobuf.InnerMessage.class))
        .isEqualTo(TestProtobuf.InnerMessage.getDescriptor());
  }

  @Test
  void rejectsUnknownOuterClass() {
    assertThatThrownBy(() -> ProtoUtils.getProtobufClass("no.such.Outer.Message"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no.such.Outer")
        .hasCauseInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void rejectsUnknownUnqualifiedClass() {
    assertThatThrownBy(() -> ProtoUtils.getProtobufClass("MissingMessage"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("MissingMessage")
        .hasCauseInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void rejectsUnknownInnerClass() {
    String name = TestProtobuf.class.getName() + ".MissingMessage";
    assertThatThrownBy(() -> ProtoUtils.getProtobufClass(name))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Could not find protobuf class " + name);
  }

  @Test
  void rejectsNonMessageClass() {
    assertThatThrownBy(() -> ProtoUtils.getProtobufClass(TestProtobuf.class.getName()))
        .isInstanceOf(ClassCastException.class)
        .hasMessageContaining(TestProtobuf.class.getName());
  }

  @Test
  void wrapsMissingBuilderMethod() {
    assertThatThrownBy(() -> ProtoUtils.getMessageBuilder(DynamicMessage.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("newBuilder")
        .hasCauseInstanceOf(NoSuchMethodException.class);
  }

  @Test
  void wrapsMissingDescriptorMethod() {
    assertThatThrownBy(() -> ProtoUtils.getMessageDescriptor(DynamicMessage.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("getDescriptor")
        .hasCauseInstanceOf(NoSuchMethodException.class);
  }

  @Test
  void wrapsBuilderInvocationFailure() {
    assertThatThrownBy(() -> ProtoUtils.getMessageBuilder(ThrowingMessage.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("InvocationTargetException")
        .hasCauseInstanceOf(InvocationTargetException.class)
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasRootCauseMessage("builder failed");
  }

  @Test
  void wrapsDescriptorInvocationFailure() {
    assertThatThrownBy(() -> ProtoUtils.getMessageDescriptor(ThrowingMessage.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("InvocationTargetException")
        .hasCauseInstanceOf(InvocationTargetException.class)
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasRootCauseMessage("descriptor failed");
  }

  public abstract static class ThrowingMessage implements Message {
    public static Message.Builder newBuilder() {
      throw new IllegalStateException("builder failed");
    }

    public static Descriptor getDescriptor() {
      throw new IllegalStateException("descriptor failed");
    }
  }
}
