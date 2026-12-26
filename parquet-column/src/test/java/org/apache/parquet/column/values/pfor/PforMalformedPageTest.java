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
package org.apache.parquet.column.values.pfor;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Mutates valid PFOR pages at random and reads them. A mutated page must either decode to the
 * requested number of values or fail with a ParquetDecodingException; any other exception, such as
 * an index or buffer error, means the reader trusted a field it had not checked.
 */
@Timeout(60)
public class PforMalformedPageTest {

  private static final int MUTATIONS_PER_PAGE = 4000;

  private static final class Page {
    final String name;
    final byte[] bytes;
    final int count;
    final boolean longs;

    Page(String name, byte[] bytes, int count, boolean longs) {
      this.name = name;
      this.bytes = bytes;
      this.count = count;
      this.longs = longs;
    }
  }

  private static byte[] ints(PforValuesWriter.IntPforValuesWriter writer, int[] values) throws Exception {
    for (int value : values) {
      writer.writeInteger(value);
    }
    byte[] page = writer.getBytes().toByteArray();
    writer.close();
    return page;
  }

  private static byte[] longs(PforValuesWriter.LongPforValuesWriter writer, long[] values) throws Exception {
    for (long value : values) {
      writer.writeLong(value);
    }
    byte[] page = writer.getBytes().toByteArray();
    writer.close();
    return page;
  }

  private static List<Page> pages() throws Exception {
    Random random = new Random(5);
    int n = 2348;
    int[] sorted = new int[n];
    int[] noisy = new int[n];
    int[] outliers = new int[n];
    int x = 1000;
    for (int i = 0; i < n; i++) {
      sorted[i] = x += random.nextInt(7);
      noisy[i] = random.nextInt();
      outliers[i] = 50 + random.nextInt(16);
      if (i % 97 == 0) {
        outliers[i] = random.nextInt();
      }
    }
    long[] longSorted = new long[n];
    long[] longOutliers = new long[n];
    long y = 1L << 40;
    for (int i = 0; i < n; i++) {
      longSorted[i] = y += random.nextInt(1000);
      longOutliers[i] = i % 89 == 0 ? random.nextLong() : 7 + random.nextInt(8);
    }
    PforConfig raw = new PforConfig(PforConfig.DeltaMode.DISABLED);
    PforConfig seq = new PforConfig(PforConfig.DeltaMode.SEQUENTIAL);
    List<Page> pages = new ArrayList<>();
    pages.add(new Page(
        "int sequential",
        ints(
            new PforValuesWriter.IntPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), raw),
            noisy),
        n,
        false));
    pages.add(new Page(
        "int exceptions",
        ints(
            new PforValuesWriter.IntPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), raw),
            outliers),
        n,
        false));
    pages.add(new Page(
        "int delta",
        ints(
            new PforValuesWriter.IntPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), seq),
            sorted),
        n,
        false));
    pages.add(new Page(
        "long sequential",
        longs(
            new PforValuesWriter.LongPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), raw),
            longOutliers),
        n,
        true));
    pages.add(new Page(
        "long delta",
        longs(
            new PforValuesWriter.LongPforValuesWriter(1 << 16, 1 << 20, new HeapByteBufferAllocator(), seq),
            longSorted),
        n,
        true));
    return pages;
  }

  private static byte[] mutate(byte[] page, Random random) {
    byte[] copy = page.clone();
    switch (random.nextInt(5)) {
      case 0:
        copy[random.nextInt(copy.length)] = (byte) random.nextInt();
        break;
      case 1:
        copy[random.nextInt(Math.min(copy.length, 64))] = (byte) random.nextInt();
        break;
      case 2:
        return java.util.Arrays.copyOf(copy, random.nextInt(copy.length));
      case 3: {
        int at = random.nextInt(copy.length - 4);
        int[] extremes = {0, -1, Integer.MAX_VALUE, Integer.MIN_VALUE, 1 << 16, 1 << 15, 1024, 1025};
        int v = extremes[random.nextInt(extremes.length)];
        for (int i = 0; i < 4; i++) {
          copy[at + i] = (byte) (v >>> (8 * i));
        }
        break;
      }
      default:
        for (int i = 0, k = 1 + random.nextInt(8); i < k; i++) {
          copy[random.nextInt(copy.length)] ^= (byte) (1 << random.nextInt(8));
        }
    }
    return copy;
  }

  private static void readAll(Page page, byte[] bytes, int valuesCount) throws Exception {
    if (page.longs) {
      PforValuesReaderForLong reader = new PforValuesReaderForLong();
      reader.initFromPage(valuesCount, ByteBufferInputStream.wrap(ByteBuffer.wrap(bytes)));
      for (int i = 0; i < valuesCount; i++) {
        reader.readLong();
      }
    } else {
      PforValuesReaderForInt reader = new PforValuesReaderForInt();
      reader.initFromPage(valuesCount, ByteBufferInputStream.wrap(ByteBuffer.wrap(bytes)));
      for (int i = 0; i < valuesCount; i++) {
        reader.readInteger();
      }
    }
  }

  @Test
  public void mutatedPagesDecodeOrFailWithDecodingException() throws Exception {
    Random random = new Random(11);
    for (Page page : pages()) {
      readAll(page, page.bytes, page.count);
      int rejected = 0;
      for (int m = 0; m < MUTATIONS_PER_PAGE; m++) {
        byte[] mutated = mutate(page.bytes, random);
        try {
          readAll(page, mutated, page.count);
        } catch (ParquetDecodingException e) {
          rejected++;
        } catch (Throwable t) {
          throw new AssertionError(page.name + ", mutation " + m + ": " + t, t);
        }
      }
      assertThat(rejected).as(page.name + " rejections").isPositive();
    }
  }
}
