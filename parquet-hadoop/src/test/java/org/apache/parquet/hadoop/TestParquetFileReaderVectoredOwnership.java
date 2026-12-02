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
package org.apache.parquet.hadoop;

import static org.apache.parquet.filter2.predicate.FilterApi.intColumn;
import static org.apache.parquet.filter2.predicate.FilterApi.ltEq;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.bytes.TrackingByteBufferAllocator;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.ParquetFileRange;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestParquetFileReaderVectoredOwnership {
  private static final int ROWS = 128;
  private static final int MAXIMUM_ALLOCATION = 128;
  private static final MessageType SCHEMA =
      MessageTypeParser.parseMessageType("message test { required int32 id; required binary padding (UTF8); }");

  @TempDir
  private java.nio.file.Path tempDir;

  private HadoopInputFile inputFile;
  private ParquetMetadata footer;

  @BeforeEach
  void writeFile() throws IOException {
    Configuration conf = new Configuration();
    Path path = new Path(tempDir.resolve("ownership.parquet").toUri());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withConf(conf)
        .withType(SCHEMA)
        .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
        .withRowGroupSize(256 * 1024)
        .withPageSize(128)
        .withPageRowCountLimit(8)
        .withDictionaryEncoding(false)
        .build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(SCHEMA);
      for (int row = 0; row < ROWS; row++) {
        writer.write(factory.newGroup().append("id", row).append("padding", "padding_" + row));
      }
    }
    inputFile = HadoopInputFile.fromPath(path, conf);
    footer = ParquetFileReader.readFooter(conf, path);
  }

  @Test
  void testReleasesOriginalVectoredBuffersWhenRowGroupCloses() throws Exception {
    assertSuccessfulReadReleasesBuffers(ReadMode.ORIGINALS);
  }

  @Test
  void testSupportsLargerMergedAllocationAndReleasesOriginalAndChecksumBuffers() throws Exception {
    assertSuccessfulReadReleasesBuffers(ReadMode.SLICES);
  }

  @Test
  void testReaderCloseReleasesBuffersFromLastSequentialRowGroup() throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      try (ParquetFileReader reader = ParquetFileReader.open(
          inputFile, footer, options(tracking), new OwnedStream(inputFile.newStream(), ReadMode.SLICES))) {
        PageReadStore pages = reader.readNextRowGroup();
        assertThat(pages.getRowCount()).isEqualTo(ROWS);
        assertThat(delegate.allocations.get()).isPositive();
        assertThat(delegate.releases.get()).isZero();
      }
      assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
    }
  }

  @Test
  void testReleasesSlicedBuffersForFilteredRowGroup() throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      ParquetReadOptions readOptions = ParquetReadOptions.builder()
          .withAllocator(tracking)
          .withUseHadoopVectoredIo(true)
          .withMaxAllocationInBytes(MAXIMUM_ALLOCATION)
          .useColumnIndexFilter(true)
          .withRecordFilter(FilterCompat.get(ltEq(intColumn("id"), 63)))
          .build();
      try (ParquetFileReader reader = ParquetFileReader.open(
          inputFile, footer, readOptions, new OwnedStream(inputFile.newStream(), ReadMode.SLICES))) {
        try (PageReadStore pages = reader.readFilteredRowGroup(0)) {
          assertThat(pages.getRowCount()).isGreaterThan(0).isLessThan(ROWS);
          assertThat(pages.getRowIndexes()).isPresent();
          PrimitiveIterator.OfLong indexes = pages.getRowIndexes().get();
          RecordReader<Group> records = new ColumnIOFactory()
              .getColumnIO(SCHEMA)
              .getRecordReader(pages, new GroupRecordConverter(SCHEMA));
          for (long row = 0; row < pages.getRowCount(); row++) {
            long expectedIndex = indexes.nextLong();
            Group record = records.read();
            assertThat(record.getInteger("id", 0)).isEqualTo(expectedIndex);
            assertThat(record.getString("padding", 0)).isEqualTo("padding_" + expectedIndex);
          }
        }
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      }
    }
  }

  private void assertSuccessfulReadReleasesBuffers(ReadMode mode) throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      OwnedStream stream = new OwnedStream(inputFile.newStream(), mode);
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, options(tracking), stream)) {
        try (PageReadStore pages = reader.readRowGroup(0)) {
          assertThat(pages.getRowCount()).isEqualTo(ROWS);
          RecordReader<Group> records = new ColumnIOFactory()
              .getColumnIO(SCHEMA)
              .getRecordReader(pages, new GroupRecordConverter(SCHEMA));
          for (int row = 0; row < ROWS; row++) {
            Group record = records.read();
            assertThat(record.getInteger("id", 0)).isEqualTo(row);
            assertThat(record.getString("padding", 0)).isEqualTo("padding_" + row);
          }
          assertThat(delegate.releases.get()).isZero();
        }
        assertThat(stream.rangeCount).isGreaterThan(1);
        assertThat(stream.maximumRangeLength).isLessThanOrEqualTo(MAXIMUM_ALLOCATION);
        if (mode == ReadMode.SLICES) {
          assertThat(delegate.allocations.get()).isEqualTo(2);
          assertThat(delegate.maximumAllocation.get()).isGreaterThan(MAXIMUM_ALLOCATION);
        } else {
          assertThat(delegate.allocations.get()).isEqualTo(stream.rangeCount);
          assertThat(delegate.maximumAllocation.get()).isLessThanOrEqualTo(MAXIMUM_ALLOCATION);
        }
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      }
    }
  }

  @Test
  void testReleasesTransferredBuffersWhenPageHeaderParsingFails() throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      try (ParquetFileReader reader = ParquetFileReader.open(
          inputFile, footer, options(tracking), new OwnedStream(inputFile.newStream(), ReadMode.CORRUPT))) {
        assertThatThrownBy(() -> reader.readRowGroup(0))
            .isInstanceOf(IOException.class)
            .hasMessageStartingWith("can not read class org.apache.parquet.format.PageHeader");
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      }
      assertThat(delegate.allocations.get()).isPositive();
      assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
    }
  }

  @Test
  void testReleasesFailedAndSuccessfulAllocationsAfterAllRangesFinish() throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      OwnedStream stream = new OwnedStream(inputFile.newStream(), ReadMode.FAILED_RANGE);
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, options(tracking), stream)) {
        try {
          assertThatThrownBy(() -> reader.readRowGroup(0))
              .isInstanceOf(IOException.class)
              .hasMessage("injected range failure after allocation");
          // All range futures already finished. Reclamation must not wait for deferred stream closure,
          // otherwise an outer allocator.close() can race the delayed release.
          assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
        } finally {
          stream.allowClose.countDown();
        }
      }
      assertThat(delegate.allocations.get()).isGreaterThan(1);
      assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
    }
  }

  @ParameterizedTest
  @MethodSource("initialReadFailures")
  void testErrorWhileDrainingInvalidatesReaderAndRetainsBuffersUntilAllRangesFinish(Throwable initialFailure)
      throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      ErrorWhileDrainingStream stream = new ErrorWhileDrainingStream(inputFile.newStream(), initialFailure);
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, options(tracking), stream)) {
        try {
          assertThatThrownBy(() -> reader.readRowGroup(0))
              .isInstanceOf(AssertionError.class)
              .hasMessage("injected sibling error")
              .isSameAs(stream.siblingError);
          assertThat(stream.siblingError.getSuppressed()).hasSize(1);
          Throwable original = stream.siblingError.getSuppressed()[0];
          if (initialFailure instanceof IllegalArgumentException
              || initialFailure instanceof UnsupportedOperationException) {
            assertThat(original)
                .isInstanceOf(IOException.class)
                .hasMessage("Vectored read failed after asynchronous reads may have been submitted")
                .hasCause(initialFailure);
          } else {
            assertThat(original).isSameAs(initialFailure);
          }
          assertThat(delegate.allocations.get()).isGreaterThanOrEqualTo(3);
          assertThat(delegate.releases.get()).isZero();
          assertThatThrownBy(() -> reader.readRowGroup(0))
              .isInstanceOf(IOException.class)
              .hasMessage("Cannot reuse a reader after a vectored read failure");
          assertThat(stream.vectorCalls).isEqualTo(1);

          stream.closeCompleted.get(10, TimeUnit.SECONDS);
          // A backend may continue using allocated memory after its stream closes.
          assertThat(stream.pendingRead.isDone()).isFalse();
          assertThat(delegate.releases.get()).isZero();
        } finally {
          stream.finishPendingRead();
        }
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      }
      assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
    }
  }

  private static Stream<Throwable> initialReadFailures() {
    return Stream.of(
        new IOException("injected initial IO failure"),
        new IllegalArgumentException("injected initial argument failure"),
        new UnsupportedOperationException("injected initial unsupported failure"),
        new AssertionError("injected initial error"));
  }

  @Test
  void testInterruptedAdmissionLeavesReaderUsable() throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      OwnedStream stream = new OwnedStream(inputFile.newStream(), ReadMode.ORIGINALS);
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, options(tracking), stream)) {
        try {
          Thread.currentThread().interrupt();
          assertThatThrownBy(() -> reader.readRowGroup(0))
              .isInstanceOf(InterruptedIOException.class)
              .hasMessage("Interrupted waiting for vectored read worker capacity")
              .hasCauseInstanceOf(InterruptedException.class);
          assertThat(Thread.currentThread().isInterrupted()).isTrue();
          assertThat(stream.vectorCalls).isZero();
          assertThat(stream.closeCalls.get()).isZero();
          assertThat(delegate.allocations.get()).isZero();
        } finally {
          Thread.interrupted();
        }

        try (PageReadStore pages = reader.readRowGroup(0)) {
          assertThat(pages.getRowCount()).isEqualTo(ROWS);
          assertThat(delegate.allocations.get()).isPositive();
        }
        assertThat(stream.vectorCalls).isEqualTo(1);
        assertThat(stream.closeCalls.get()).isZero();
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      }
      assertThat(stream.closeCalls.get()).isEqualTo(1);
    }
  }

  @Test
  void testCallerExecutorIsSharedByBaseAndHadoopOptionsAndTheirCopies() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      Thread worker = executor.submit(Thread::currentThread).get(10, TimeUnit.SECONDS);
      VectoredReadExecutor vectoredExecutor = new VectoredReadExecutor(executor, 1);
      ParquetReadOptions baseOptions = ParquetReadOptions.builder()
          .withAllocator(tracking)
          .withUseHadoopVectoredIo(true)
          .withMaxAllocationInBytes(MAXIMUM_ALLOCATION)
          .withVectoredReadExecutor(vectoredExecutor)
          .build();
      ParquetReadOptions hadoopOptions = HadoopReadOptions.builder(new Configuration())
          .withAllocator(tracking)
          .withUseHadoopVectoredIo(true)
          .withMaxAllocationInBytes(MAXIMUM_ALLOCATION)
          .withVectoredReadExecutor(vectoredExecutor)
          .build();
      assertThat(hadoopOptions).isInstanceOf(HadoopReadOptions.class);
      List<ParquetReadOptions> readOptions = Arrays.asList(
          baseOptions,
          hadoopOptions,
          ParquetReadOptions.builder().copy(baseOptions).build(),
          HadoopReadOptions.builder(new Configuration())
              .copy(baseOptions)
              .build(),
          ParquetReadOptions.builder().copy(hadoopOptions).build(),
          HadoopReadOptions.builder(new Configuration())
              .copy(hadoopOptions)
              .build());

      for (ParquetReadOptions readOption : readOptions) {
        assertThat(readOption.getVectoredReadExecutor()).isSameAs(vectoredExecutor);
        OwnedStream stream = new OwnedStream(inputFile.newStream(), ReadMode.ORIGINALS);
        try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, readOption, stream)) {
          try (PageReadStore pages = reader.readRowGroup(0)) {
            assertThat(pages.getRowCount()).isEqualTo(ROWS);
            RecordReader<Group> records = new ColumnIOFactory()
                .getColumnIO(SCHEMA)
                .getRecordReader(pages, new GroupRecordConverter(SCHEMA));
            for (int row = 0; row < ROWS; row++) {
              Group record = records.read();
              assertThat(record.getInteger("id", 0)).isEqualTo(row);
              assertThat(record.getString("padding", 0)).isEqualTo("padding_" + row);
            }
          }
          assertThat(stream.submissionThread).isSameAs(worker);
          assertThat(stream.vectorCalls).isEqualTo(1);
        }
        assertThat(stream.closeCalls.get()).isEqualTo(1);
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
        assertThat(executor.isShutdown()).isFalse();
      }
      assertThat(executor.submit(Thread::currentThread).get(10, TimeUnit.SECONDS))
          .isSameAs(worker);
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void testCallerExecutorRemainsUsableAfterErrorCleanupAndReaderClose() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      Thread worker = executor.submit(Thread::currentThread).get(10, TimeUnit.SECONDS);
      ParquetReadOptions readOptions = ParquetReadOptions.builder()
          .withAllocator(tracking)
          .withUseHadoopVectoredIo(true)
          .withMaxAllocationInBytes(MAXIMUM_ALLOCATION)
          .withVectoredReadExecutor(new VectoredReadExecutor(executor, 1))
          .build();
      ErrorWhileDrainingStream stream =
          new ErrorWhileDrainingStream(inputFile.newStream(), new IOException("injected initial IO failure"));
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, readOptions, stream)) {
        try {
          assertThatThrownBy(() -> reader.readRowGroup(0))
              .isInstanceOf(AssertionError.class)
              .hasMessage("injected sibling error")
              .isSameAs(stream.siblingError);
          assertThat(stream.submissionThread).isSameAs(worker);
          stream.closeCompleted.get(10, TimeUnit.SECONDS);
          assertThat(stream.closeThread).isSameAs(worker);
          assertThat(stream.pendingRead.isDone()).isFalse();
          assertThat(delegate.releases.get()).isZero();
        } finally {
          stream.finishPendingRead();
        }
      }
      assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      assertThat(executor.isShutdown()).isFalse();
      assertThat(executor.submit(Thread::currentThread).get(10, TimeUnit.SECONDS))
          .isSameAs(worker);

      OwnedStream nextStream = new OwnedStream(inputFile.newStream(), ReadMode.ORIGINALS);
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, readOptions, nextStream);
          PageReadStore pages = reader.readRowGroup(0)) {
        assertThat(pages.getRowCount()).isEqualTo(ROWS);
        assertThat(nextStream.submissionThread).isSameAs(worker);
      }
      assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      assertThat(executor.isShutdown()).isFalse();
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void testInlineExecutorRejectionLeavesReaderAndCapacityUsable() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate)) {
      Thread worker = executor.submit(Thread::currentThread).get(10, TimeUnit.SECONDS);
      AtomicBoolean inlineNext = new AtomicBoolean(true);
      VectoredReadExecutor vectoredExecutor = new VectoredReadExecutor(
          task -> {
            if (inlineNext.getAndSet(false)) {
              task.run();
            } else {
              executor.execute(task);
            }
          },
          1);
      ParquetReadOptions readOptions = ParquetReadOptions.builder()
          .withAllocator(tracking)
          .withUseHadoopVectoredIo(true)
          .withMaxAllocationInBytes(MAXIMUM_ALLOCATION)
          .withVectoredReadExecutor(vectoredExecutor)
          .build();
      OwnedStream stream = new OwnedStream(inputFile.newStream(), ReadMode.ORIGINALS);
      try (ParquetFileReader reader = ParquetFileReader.open(inputFile, footer, readOptions, stream)) {
        // Run on a daemon worker so a regression that deadlocks inline execution fails the bounded wait.
        FutureTask<Void> rejectedRead = new FutureTask<>(() -> {
          try (PageReadStore ignored = reader.readRowGroup(0)) {
            return null;
          }
        });
        Thread readingThread = new Thread(rejectedRead, "parquet-inline-rejection-test");
        readingThread.setDaemon(true);
        readingThread.start();
        assertThatThrownBy(() -> rejectedRead.get(10, TimeUnit.SECONDS))
            .isInstanceOf(ExecutionException.class)
            .hasMessageContaining("Vectored read executor must not execute tasks inline")
            .hasCauseInstanceOf(RejectedExecutionException.class);
        assertThat(stream.vectorCalls).isZero();
        assertThat(stream.closeCalls.get()).isZero();
        assertThat(delegate.allocations.get()).isZero();

        try (PageReadStore pages = reader.readRowGroup(0)) {
          assertThat(pages.getRowCount()).isEqualTo(ROWS);
          assertThat(stream.submissionThread).isSameAs(worker);
        }
        assertThat(stream.vectorCalls).isEqualTo(1);
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      }
      assertThat(executor.isShutdown()).isFalse();
    } finally {
      executor.shutdownNow();
      assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
  }

  private static ParquetReadOptions options(ByteBufferAllocator allocator) {
    return ParquetReadOptions.builder()
        .withAllocator(allocator)
        .withUseHadoopVectoredIo(true)
        .withMaxAllocationInBytes(MAXIMUM_ALLOCATION)
        .build();
  }

  private enum ReadMode {
    ORIGINALS,
    SLICES,
    CORRUPT,
    FAILED_RANGE
  }

  private static final class CountingAllocator extends HeapByteBufferAllocator {
    private final AtomicInteger allocations = new AtomicInteger();
    private final AtomicInteger releases = new AtomicInteger();
    private final AtomicInteger maximumAllocation = new AtomicInteger();

    @Override
    public ByteBuffer allocate(int size) {
      allocations.incrementAndGet();
      maximumAllocation.accumulateAndGet(size, Math::max);
      return super.allocate(size);
    }

    @Override
    public void release(ByteBuffer buffer) {
      releases.incrementAndGet();
    }
  }

  private static final class ErrorWhileDrainingStream extends DelegatingSeekableInputStream {
    private final SeekableInputStream delegate;
    private final Throwable initialFailure;
    private final AssertionError siblingError = new AssertionError("injected sibling error");
    private final CompletableFuture<ByteBuffer> pendingRead = new CompletableFuture<>();
    private final CompletableFuture<Void> closeCompleted = new CompletableFuture<>();
    private ByteBuffer pendingBuffer;
    private int vectorCalls;
    private Thread submissionThread;
    private Thread closeThread;

    private ErrorWhileDrainingStream(SeekableInputStream delegate, Throwable initialFailure) {
      super(delegate);
      this.delegate = delegate;
      this.initialFailure = initialFailure;
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      delegate.seek(newPos);
    }

    @Override
    public boolean readVectoredAvailable(ByteBufferAllocator allocator) {
      return true;
    }

    @Override
    public void readVectored(List<ParquetFileRange> ranges, ByteBufferAllocator allocator) {
      vectorCalls++;
      submissionThread = Thread.currentThread();
      assertThat(ranges).hasSizeGreaterThanOrEqualTo(3);
      for (int index = 0; index < ranges.size(); index++) {
        ParquetFileRange range = ranges.get(index);
        ByteBuffer buffer = allocator.allocate(range.getLength());
        CompletableFuture<ByteBuffer> future;
        if (index == 0) {
          future = new CompletableFuture<>();
          future.completeExceptionally(initialFailure);
        } else if (index == 1) {
          future = new CompletableFuture<ByteBuffer>() {
            @Override
            public ByteBuffer get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
              // Remain pending until the reader starts draining after the first range fails.
              completeExceptionally(siblingError);
              return super.get(timeout, unit);
            }
          };
        } else if (index == 2) {
          future = pendingRead;
          pendingBuffer = buffer;
        } else {
          future = CompletableFuture.completedFuture(buffer);
        }
        range.setDataReadFuture(future);
      }
    }

    private void finishPendingRead() {
      if (pendingBuffer != null) {
        pendingBuffer.put(0, (byte) 1);
        pendingRead.complete(pendingBuffer);
      }
    }

    @Override
    public void close() throws IOException {
      closeThread = Thread.currentThread();
      try {
        super.close();
      } finally {
        closeCompleted.complete(null);
      }
    }
  }

  /** Supports vectored IO independently of the Hadoop version used to run the test. */
  private static final class OwnedStream extends DelegatingSeekableInputStream {
    private final SeekableInputStream delegate;
    private final ReadMode mode;
    private final CountDownLatch allowClose = new CountDownLatch(1);
    private final AtomicInteger closeCalls = new AtomicInteger();
    private int vectorCalls;
    private Thread submissionThread;
    private int rangeCount;
    private int maximumRangeLength;

    OwnedStream(SeekableInputStream delegate, ReadMode mode) {
      super(delegate);
      this.delegate = delegate;
      this.mode = mode;
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      delegate.seek(newPos);
    }

    @Override
    public boolean readVectoredAvailable(ByteBufferAllocator allocator) {
      return true;
    }

    @Override
    public void close() throws IOException {
      closeCalls.incrementAndGet();
      try {
        if (mode == ReadMode.FAILED_RANGE) {
          try {
            if (!allowClose.await(10, TimeUnit.SECONDS)) {
              throw new IOException("Test did not unblock stream closure");
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for test stream closure", e);
          }
        }
      } finally {
        super.close();
      }
    }

    @Override
    public void readVectored(List<ParquetFileRange> ranges, ByteBufferAllocator allocator) throws IOException {
      vectorCalls++;
      submissionThread = Thread.currentThread();
      rangeCount = ranges.size();
      ByteBuffer merged = null;
      if (mode == ReadMode.SLICES) {
        // Model filesystem coalescing and checksum verification: several result slices share one original,
        // while an additional checksum allocation does not appear in any returned range.
        int totalLength =
            ranges.stream().mapToInt(ParquetFileRange::getLength).sum();
        merged = allocator.allocate(totalLength);
        allocator.allocate(8);
      }
      for (int index = 0; index < ranges.size(); index++) {
        ParquetFileRange range = ranges.get(index);
        maximumRangeLength = Math.max(maximumRangeLength, range.getLength());
        ByteBuffer buffer;
        if (merged == null) {
          buffer = allocator.allocate(range.getLength());
        } else {
          buffer = merged.slice();
          buffer.limit(range.getLength());
          buffer = buffer.slice();
          merged.position(merged.position() + range.getLength());
        }
        if (mode == ReadMode.CORRUPT) {
          buffer.position(range.getLength()); // Zero-filled bytes are not a valid page header.
        } else {
          delegate.seek(range.getOffset());
          delegate.readFully(buffer);
        }
        buffer.flip();
        CompletableFuture<ByteBuffer> future = new CompletableFuture<>();
        if (mode == ReadMode.FAILED_RANGE && index == 0) {
          future.completeExceptionally(new IOException("injected range failure after allocation"));
        } else {
          future.complete(buffer);
        }
        range.setDataReadFuture(future);
      }
    }
  }
}
