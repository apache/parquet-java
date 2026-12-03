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
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.pfor.PforValuesWriter;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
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

/**
 * Encoding-level micro-benchmarks for PFOR, with PLAIN on the same data as a baseline.
 *
 * <p>{@code narrow} data packs at 17 bits with no exceptions; {@code outliers} has the same distribution
 * with 1% of the values far outside the range, stored as exceptions; {@code random} needs the
 * full width, PFOR's worst case.
 *
 * <p>Each invocation encodes {@value #VALUE_COUNT} values; throughput is reported per-value via
 * {@link OperationsPerInvocation}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class PforEncodingBenchmark {

  static final int VALUE_COUNT = 1_000_000;
  private static final int INIT_SLAB_SIZE = 64 * 1024;
  private static final int PAGE_SIZE = 16 * 1024 * 1024;

  @Param({"narrow", "outliers", "random"})
  public String data;

  private int[] intData;
  private long[] longData;

  @Setup(Level.Trial)
  public void setup() {
    intData = ints(data, VALUE_COUNT);
    longData = longs(data, VALUE_COUNT);
  }

  static int[] ints(String data, int count) {
    Random random = new Random(42);
    int[] values = new int[count];
    for (int i = 0; i < count; i++) {
      values[i] = "random".equals(data) ? random.nextInt() : 100_000 + random.nextInt(100_000);
      if ("outliers".equals(data) && random.nextInt(100) == 0) {
        values[i] = Integer.MAX_VALUE - random.nextInt(1000);
      }
    }
    return values;
  }

  static long[] longs(String data, int count) {
    Random random = new Random(42);
    long[] values = new long[count];
    for (int i = 0; i < count; i++) {
      values[i] = "random".equals(data) ? random.nextLong() : 1_700_000_000_000L + random.nextInt(100_000);
      if ("outliers".equals(data) && random.nextInt(100) == 0) {
        values[i] = Long.MAX_VALUE - random.nextInt(1000);
      }
    }
    return values;
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public byte[] encodeInt() throws IOException {
    return encodeInts(new PforValuesWriter.IntPforValuesWriter(
        INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator(), true, false));
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public byte[] encodeIntPlain() throws IOException {
    return encodeInts(new PlainValuesWriter(INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator()));
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public byte[] encodeLong() throws IOException {
    return encodeLongs(new PforValuesWriter.LongPforValuesWriter(
        INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator(), true));
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public byte[] encodeLongPlain() throws IOException {
    return encodeLongs(new PlainValuesWriter(INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator()));
  }

  private byte[] encodeInts(ValuesWriter w) throws IOException {
    for (int v : intData) {
      w.writeInteger(v);
    }
    byte[] bytes = w.getBytes().toByteArray();
    w.close();
    return bytes;
  }

  private byte[] encodeLongs(ValuesWriter w) throws IOException {
    for (long v : longData) {
      w.writeLong(v);
    }
    byte[] bytes = w.getBytes().toByteArray();
    w.close();
    return bytes;
  }
}
