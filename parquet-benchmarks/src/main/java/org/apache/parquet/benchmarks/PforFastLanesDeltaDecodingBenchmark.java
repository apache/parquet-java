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
package org.apache.parquet.benchmarks;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.pfor.PforConfig;
import org.apache.parquet.column.values.pfor.PforValuesReaderForInt;
import org.apache.parquet.column.values.pfor.PforValuesWriter;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Decodes INT32 PFOR pages whose vectors are all delta vectors, stored sequentially or in
 * FastLanes' FL_ORDER. Each value steps up from the last by a random amount below
 * {@code 2^bitWidth}, so every vector packs its differences at that width with no exceptions. The
 * page is encoded once per trial, outside the timed code.
 *
 * <p>{@code decodeVectors} reads the first value of each vector and skips the rest, which decodes
 * every vector once without the per-value {@code readInteger} calls. Throughput is reported in bytes
 * of decoded values, 4 per value.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class PforFastLanesDeltaDecodingBenchmark {

  static final int VALUE_COUNT = 1 << 20;
  private static final int DECODED_BYTES = VALUE_COUNT * Integer.BYTES;
  private static final int VECTOR_SIZE = 1024;

  @Param({"3", "7", "11", "16", "24"})
  public int bitWidth;

  @Param({"sequential", "fastlanes"})
  public String layout;

  private byte[] page;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    Random random = new Random(bitWidth);
    int[] values = new int[VALUE_COUNT];
    int x = 0;
    for (int i = 0; i < VALUE_COUNT; i++) {
      x += random.nextInt(1 << bitWidth);
      values[i] = x;
    }
    PforConfig config = new PforConfig(
        "fastlanes".equals(layout) ? PforConfig.DeltaMode.FASTLANES : PforConfig.DeltaMode.SEQUENTIAL);
    PforValuesWriter.IntPforValuesWriter writer = new PforValuesWriter.IntPforValuesWriter(
        1 << 20, 1 << 24, new HeapByteBufferAllocator(), config);
    for (int v : values) {
      writer.writeInteger(v);
    }
    page = writer.getBytes().toByteArray();
    writer.close();

    PforValuesReaderForInt reader = reader();
    for (int i = 0; i < VALUE_COUNT; i++) {
      if (reader.readInteger() != values[i]) {
        throw new IllegalStateException(layout + " page at width " + bitWidth + " misreads value " + i);
      }
    }
  }

  private PforValuesReaderForInt reader() throws IOException {
    PforValuesReaderForInt reader = new PforValuesReaderForInt();
    reader.initFromPage(VALUE_COUNT, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
    return reader;
  }

  @Benchmark
  @OperationsPerInvocation(DECODED_BYTES)
  public void decodeVectors(Blackhole bh) throws IOException {
    PforValuesReaderForInt reader = reader();
    for (int base = 0; base < VALUE_COUNT; base += VECTOR_SIZE) {
      bh.consume(reader.readInteger());
      reader.skip(VECTOR_SIZE - 1);
    }
  }
}
