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
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesReader;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForInteger;
import org.apache.parquet.column.values.pfor.PforConstants;
import org.apache.parquet.column.values.pfor.PforValuesReaderForInt;
import org.apache.parquet.column.values.pfor.PforValuesWriter;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.hadoop.CodecFactory;
import org.apache.parquet.hadoop.codec.ZstandardCodec;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Decodes one page of 2^20 INT32 values in six ways: PLAIN compressed with LZ4_RAW, PLAIN compressed
 * with ZSTD level 1, DELTA_BINARY_PACKED with its default blocks, PFOR without delta, PFOR with
 * sequential delta vectors, and PFOR with FastLanes delta vectors. Each value is the running sum from 0 of {@code mt19937(42)() & (2^bitWidth
 * - 1)}, drawn from a local std::mt19937 so other implementations can generate the same page. Each
 * method has its own state, so a fork encodes and checks only the page it times: decoding the other
 * pages in the same JVM before warmup may change how the JIT compiles the PFOR reader and affect the
 * PFOR methods. Throughput is in decoded values.
 *
 * <p>Each method decodes the whole page from an in-memory buffer, with no page header or file:
 *
 * <ul>
 *   <li>{@code plainLz4Raw} and {@code plainZstd} decompress through {@link CodecFactory}'s heap
 *       decompressor into a reused buffer and copy it into a reused {@code int[]}. The PLAIN reader
 *       returns one value per call, so the bulk copy stands in for a PLAIN batch decode.
 *   <li>{@code deltaBinaryPacked} is {@link DeltaBinaryPackingValuesReader#initFromPage}, which decodes
 *       the whole page into the reader's own {@code long[]}. The reader has no batch read.
 *   <li>{@code pforFrame}, {@code pforSequentialDelta} and {@code pforFastLanesDelta} read the first value of each 1024-value vector
 *       and skip the rest, which decodes every vector once without the per-value calls.
 * </ul>
 *
 * <p>The methods do not do the same work, so the ratios between them are not like-for-like. The PLAIN
 * methods write all 2^20 values into a reused {@code int[]}. The PFOR methods allocate a reader per
 * call and decode each vector into that reader's 1024-value buffer, so their output never leaves 4 KiB.
 * The DELTA_BINARY_PACKED method allocates a reader per call, which fills a new 2^20-value
 * {@code long[]}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class Int32PageDecodingBenchmark {

  static final int VALUE_COUNT = 1 << 20;
  private static final int PLAIN_BYTES = VALUE_COUNT * Integer.BYTES;
  private static final int VECTOR_SIZE = 1024;

  /** std::mt19937, the 32-bit Mersenne Twister; its first output for seed 42 is 1608637542. */
  static final class Mt19937 {
    private final int[] state = new int[624];
    private int index = 624;

    Mt19937(int seed) {
      state[0] = seed;
      for (int i = 1; i < 624; i++) {
        state[i] = 1812433253 * (state[i - 1] ^ (state[i - 1] >>> 30)) + i;
      }
    }

    int next() {
      if (index >= 624) {
        for (int i = 0; i < 624; i++) {
          int y = (state[i] & 0x80000000) | (state[(i + 1) % 624] & 0x7fffffff);
          state[i] = state[(i + 397) % 624] ^ (y >>> 1) ^ ((y & 1) != 0 ? 0x9908b0df : 0);
        }
        index = 0;
      }
      int y = state[index++];
      y ^= y >>> 11;
      y ^= (y << 7) & 0x9d2c5680;
      y ^= (y << 15) & 0xefc60000;
      y ^= y >>> 18;
      return y;
    }
  }

  /** The values at {@code bitWidth} bits, and one encoded page of them. */
  @State(Scope.Thread)
  public abstract static class Page {
    @Param({"3", "7", "11", "16", "24"})
    public int bitWidth;

    private final String name;
    int[] values;
    byte[] page;

    Page(String name) {
      this.name = name;
    }

    @Setup(Level.Trial)
    public void setup() throws IOException {
      if (Integer.toUnsignedLong(new Mt19937(42).next()) != 1608637542L) {
        throw new IllegalStateException("Mt19937 does not match std::mt19937");
      }
      Mt19937 rng = new Mt19937(42);
      int mask = (1 << bitWidth) - 1;
      values = new int[VALUE_COUNT];
      int x = 0;
      for (int i = 0; i < VALUE_COUNT; i++) {
        x += rng.next() & mask;
        values[i] = x;
      }
      page = encode();
      check();
    }

    abstract byte[] encode() throws IOException;

    abstract void check() throws IOException;

    void checkValue(int i, int decoded) {
      if (decoded != values[i]) {
        throw new IllegalStateException(name + " misreads value " + i + " at width " + bitWidth);
      }
    }
  }

  abstract static class CompressedPlainPage extends Page {
    private final CompressionCodecName codecName;
    private final int[] output = new int[VALUE_COUNT];
    private final ByteBuffer plainBuffer = ByteBuffer.allocate(PLAIN_BYTES);
    private CodecFactory codecFactory;
    private CodecFactory.BytesDecompressor decompressor;

    CompressedPlainPage(CompressionCodecName codecName) {
      super("PLAIN+" + codecName);
      this.codecName = codecName;
    }

    @Override
    byte[] encode() throws IOException {
      PlainValuesWriter writer = new PlainValuesWriter(PLAIN_BYTES, PLAIN_BYTES, new HeapByteBufferAllocator());
      for (int v : values) {
        writer.writeInteger(v);
      }
      BytesInput plain = BytesInput.copy(writer.getBytes());
      writer.close();
      Configuration conf = new Configuration();
      conf.setInt(ZstandardCodec.PARQUET_COMPRESS_ZSTD_LEVEL, 1);
      codecFactory = new CodecFactory(conf, PLAIN_BYTES);
      decompressor = codecFactory.getDecompressor(codecName);
      return codecFactory.getCompressor(codecName).compress(plain).toByteArray();
    }

    @Override
    void check() throws IOException {
      if (!Arrays.equals(decode(), values)) {
        throw new IllegalStateException("PLAIN+" + codecName + " misreads the page at width " + bitWidth);
      }
    }

    int[] decode() throws IOException {
      plainBuffer.clear();
      decompressor.decompress(ByteBuffer.wrap(page), page.length, plainBuffer, PLAIN_BYTES);
      plainBuffer.flip();
      plainBuffer.order(ByteOrder.LITTLE_ENDIAN).asIntBuffer().get(output);
      return output;
    }

    @TearDown(Level.Trial)
    public void tearDown() {
      codecFactory.release();
    }
  }

  @State(Scope.Thread)
  public static class Lz4RawPage extends CompressedPlainPage {
    public Lz4RawPage() {
      super(CompressionCodecName.LZ4_RAW);
    }
  }

  @State(Scope.Thread)
  public static class ZstdPage extends CompressedPlainPage {
    public ZstdPage() {
      super(CompressionCodecName.ZSTD);
    }
  }

  @State(Scope.Thread)
  public static class DeltaBinaryPackedPage extends Page {
    public DeltaBinaryPackedPage() {
      super("DELTA_BINARY_PACKED");
    }

    @Override
    byte[] encode() throws IOException {
      DeltaBinaryPackingValuesWriterForInteger writer = new DeltaBinaryPackingValuesWriterForInteger(
          PLAIN_BYTES, PLAIN_BYTES, new HeapByteBufferAllocator());
      for (int v : values) {
        writer.writeInteger(v);
      }
      byte[] bytes = writer.getBytes().toByteArray();
      writer.close();
      return bytes;
    }

    @Override
    void check() throws IOException {
      DeltaBinaryPackingValuesReader reader = decode();
      for (int i = 0; i < VALUE_COUNT; i++) {
        checkValue(i, reader.readInteger());
      }
    }

    DeltaBinaryPackingValuesReader decode() throws IOException {
      DeltaBinaryPackingValuesReader reader = new DeltaBinaryPackingValuesReader();
      reader.initFromPage(VALUE_COUNT, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
      return reader;
    }
  }

  // Delta off gives frame-of-reference vectors. Delta forced gives delta vectors in file order, or in
  // FL_ORDER with the FastLanes layout.
  abstract static class PforPage extends Page {
    private final boolean delta;
    private final boolean fastLanesDelta;

    PforPage(String name, boolean delta, boolean fastLanesDelta) {
      super(name);
      this.delta = delta;
      this.fastLanesDelta = fastLanesDelta;
    }

    @Override
    byte[] encode() throws IOException {
      PforValuesWriter.IntPforValuesWriter writer = new PforValuesWriter.IntPforValuesWriter(
          PLAIN_BYTES, PLAIN_BYTES, new HeapByteBufferAllocator(), delta, fastLanesDelta);
      writer.setForceDelta(delta);
      for (int v : values) {
        writer.writeInteger(v);
      }
      byte[] bytes = writer.getBytes().toByteArray();
      writer.close();
      return bytes;
    }

    @Override
    void check() throws IOException {
      // Byte 0 of the page is its packing mode: 1 for FL_ORDER delta vectors, 0 otherwise.
      int expectedMode = fastLanesDelta
          ? PforConstants.PFOR_PACKING_MODE_FASTLANES_DELTA
          : PforConstants.PFOR_PACKING_MODE_FOR_BIT_PACK;
      if (page[0] != expectedMode) {
        throw new IllegalStateException("PFOR page at width " + bitWidth + " has packing mode " + page[0]
            + ", expected " + expectedMode);
      }
      PforValuesReaderForInt reader = reader();
      for (int i = 0; i < VALUE_COUNT; i++) {
        checkValue(i, reader.readInteger());
      }
    }

    PforValuesReaderForInt reader() throws IOException {
      PforValuesReaderForInt reader = new PforValuesReaderForInt();
      reader.initFromPage(VALUE_COUNT, ByteBufferInputStream.wrap(ByteBuffer.wrap(page)));
      return reader;
    }

    void decodeVectors(Blackhole bh) throws IOException {
      PforValuesReaderForInt reader = reader();
      for (int base = 0; base < VALUE_COUNT; base += VECTOR_SIZE) {
        bh.consume(reader.readInteger());
        reader.skip(VECTOR_SIZE - 1);
      }
    }
  }

  @State(Scope.Thread)
  public static class PforFramePage extends PforPage {
    public PforFramePage() {
      super("PFOR", false, false);
    }
  }

  @State(Scope.Thread)
  public static class PforSequentialDeltaPage extends PforPage {
    public PforSequentialDeltaPage() {
      super("PFOR sequential delta", true, false);
    }
  }

  @State(Scope.Thread)
  public static class PforFastLanesDeltaPage extends PforPage {
    public PforFastLanesDeltaPage() {
      super("PFOR FastLanes delta", true, true);
    }
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public int[] plainLz4Raw(Lz4RawPage page) throws IOException {
    return page.decode();
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public int[] plainZstd(ZstdPage page) throws IOException {
    return page.decode();
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public DeltaBinaryPackingValuesReader deltaBinaryPacked(DeltaBinaryPackedPage page) throws IOException {
    return page.decode();
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void pforFrame(PforFramePage page, Blackhole bh) throws IOException {
    page.decodeVectors(bh);
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void pforSequentialDelta(PforSequentialDeltaPage page, Blackhole bh) throws IOException {
    page.decodeVectors(bh);
  }

  @Benchmark
  @OperationsPerInvocation(VALUE_COUNT)
  public void pforFastLanesDelta(PforFastLanesDeltaPage page, Blackhole bh) throws IOException {
    page.decodeVectors(bh);
  }
}
