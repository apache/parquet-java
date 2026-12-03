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
import java.util.concurrent.TimeUnit;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.pfor.PforValuesReaderForInt;
import org.apache.parquet.column.values.pfor.PforValuesReaderForLong;
import org.apache.parquet.column.values.pfor.PforValuesWriter;
import org.apache.parquet.column.values.plain.PlainValuesReader;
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
import org.openjdk.jmh.infra.Blackhole;

/**
 * Decoding-level micro-benchmarks for PFOR, with PLAIN on the same data as a baseline. The data
 * sets are those of {@link PforEncodingBenchmark}.
 *
 * <p>Each invocation decodes {@value #VALUE_COUNT} values; throughput is reported per-value via
 * {@link OperationsPerInvocation}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class PforDecodingBenchmark {

  static final int VALUE_COUNT = 100_000;
  private static final int INIT_SLAB_SIZE = 64 * 1024;
  private static final int PAGE_SIZE = 4 * 1024 * 1024;

  @Param({"narrow", "outliers", "random"})
  public String data;

  private byte[] pforIntPage;
  private byte[] plainIntPage;
  private byte[] pforLongPage;
  private byte[] plainLongPage;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    int[] ints = PforEncodingBenchmark.ints(data, VALUE_COUNT);
    long[] longs = PforEncodingBenchmark.longs(data, VALUE_COUNT);
    pforIntPage = page(
        new PforValuesWriter.IntPforValuesWriter(
            INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator(), true, false),
        ints);
    plainIntPage = page(new PlainValuesWriter(INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator()), ints);
    pforLongPage = page(
        new PforValuesWriter.LongPforValuesWriter(
            INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator(), true),
        longs);
    plainLongPage = page(new PlainValuesWriter(INIT_SLAB_SIZE, PAGE_SIZE, new HeapByteBufferAllocator()), longs);
  }

  private static byte[] page(ValuesWriter w, int[] values) throws IOException {
    for (int v : values) {
      w.writeInteger(v);
    }
    byte[] bytes = w.getBytes().toByteArray();
    w.close();
    return bytes;
  }

  private static byte[] page(ValuesWriter w, long[] values) throws IOException {
    for (long v : values) {
      w.writeLong(v);
    }
    byte[] bytes = w.getBytes().toByteArray();
    w.close();
    return bytes;
  }

  private static void init(ValuesReader r, byte[] page) throws IOException {
    r.initFromPage(VALUE_COUNT, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void decodeInt(Blackhole bh) throws IOException {
    PforValuesReaderForInt r = new PforValuesReaderForInt();
    init(r, pforIntPage);
    for (int i = 0; i < VALUE_COUNT; i++) {
      bh.consume(r.readInteger());
    }
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void decodeIntPlain(Blackhole bh) throws IOException {
    PlainValuesReader.IntegerPlainValuesReader r = new PlainValuesReader.IntegerPlainValuesReader();
    init(r, plainIntPage);
    for (int i = 0; i < VALUE_COUNT; i++) {
      bh.consume(r.readInteger());
    }
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void decodeLong(Blackhole bh) throws IOException {
    PforValuesReaderForLong r = new PforValuesReaderForLong();
    init(r, pforLongPage);
    for (int i = 0; i < VALUE_COUNT; i++) {
      bh.consume(r.readLong());
    }
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void decodeLongPlain(Blackhole bh) throws IOException {
    PlainValuesReader.LongPlainValuesReader r = new PlainValuesReader.LongPlainValuesReader();
    init(r, plainLongPage);
    for (int i = 0; i < VALUE_COUNT; i++) {
      bh.consume(r.readLong());
    }
  }
}
