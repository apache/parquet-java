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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.bytes.ByteBufferReleaser;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.bytes.TrackingByteBufferAllocator;
import org.apache.parquet.util.AutoCloseables;
import org.junit.jupiter.api.Test;

class TestVectoredReadBufferAllocator {
  @Test
  void testTransfersOriginalBuffersAndAdditionalChecksumAllocations() {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate);
        VectoredReadBufferAllocator owner = new VectoredReadBufferAllocator(tracking);
        ByteBufferReleaser rowGroup = new ByteBufferReleaser(tracking)) {
      ByteBuffer first = owner.allocate(32);
      ByteBuffer second = owner.allocate(32);
      owner.allocate(8); // A filesystem checksum allocation does not appear in the range results.
      assertThat(second).isEqualTo(first); // Content equality must not collapse distinct original allocations.
      ByteBuffer firstResult = first.slice();
      ByteBuffer secondResult = second.slice();
      assertThat(firstResult).isNotSameAs(first);
      assertThat(secondResult).isNotSameAs(second);

      owner.transferTo(rowGroup);
      owner.close();
      assertThat(delegate.releases.get()).isZero();
      firstResult.put(0, (byte) 37);
      assertThat(first.get(0)).isEqualTo((byte) 37);
      assertThatThrownBy(() -> owner.allocate(1))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("Vectored read is no longer accepting buffer allocations");
      assertThatThrownBy(() -> owner.transferTo(rowGroup))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("Vectored read buffer ownership has already been stopped or transferred");

      rowGroup.close();
      assertThat(delegate.releases.get()).isEqualTo(3);
    }
    assertThat(delegate.releases.get()).isEqualTo(3);
  }

  @Test
  void testStopAllocatingDoesNotReleaseBuffersStillUsedByIo() {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate);
        VectoredReadBufferAllocator owner = new VectoredReadBufferAllocator(tracking);
        ByteBufferReleaser rowGroup = new ByteBufferReleaser(tracking)) {
      ByteBuffer buffer = owner.allocate(32);
      owner.stopAllocating();
      owner.stopAllocating();
      assertThatThrownBy(() -> owner.allocate(16))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("Vectored read is no longer accepting buffer allocations");
      assertThatThrownBy(() -> owner.transferTo(rowGroup))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("Vectored read buffer ownership has already been stopped or transferred");
      assertThat(delegate.allocations.get()).isEqualTo(1);
      assertThat(delegate.releases.get()).isZero();
      buffer.putInt(0, 1234); // An already accepted read may still finish after abort.
      assertThat(buffer.getInt(0)).isEqualTo(1234);

      owner.close(); // The caller has now established that the read finished.
      owner.close();
      assertThat(delegate.releases.get()).isEqualTo(1);
    }
  }

  @Test
  void testBackendReleasedOriginalIsNotReleasedAgain() {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate);
        VectoredReadBufferAllocator owner = new VectoredReadBufferAllocator(tracking);
        ByteBufferReleaser rowGroup = new ByteBufferReleaser(tracking)) {
      ByteBuffer original = owner.allocate(32);
      owner.allocate(32);
      assertThatThrownBy(() -> owner.release(original.slice()))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Buffer is not owned by this vectored read");
      assertThat(delegate.releases.get()).isZero();
      owner.release(original);
      assertThat(delegate.releases.get()).isEqualTo(1);
      assertThatThrownBy(() -> owner.release(original))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Buffer is not owned by this vectored read");

      owner.transferTo(rowGroup);
      owner.close();
      rowGroup.close();
      assertThat(delegate.releases.get()).isEqualTo(2);
    }
  }

  @Test
  void testAbortDoesNotWaitForBlockedDelegateAllocation() throws Exception {
    CountDownLatch allocationStarted = new CountDownLatch(1);
    CountDownLatch allowAllocation = new CountDownLatch(1);
    AtomicInteger releases = new AtomicInteger();
    ByteBufferAllocator delegate = new HeapByteBufferAllocator() {
      @Override
      public ByteBuffer allocate(int size) {
        allocationStarted.countDown();
        try {
          if (!allowAllocation.await(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Test did not unblock allocation");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
        return super.allocate(size);
      }

      @Override
      public void release(ByteBuffer buffer) {
        releases.incrementAndGet();
      }
    };
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate);
        VectoredReadBufferAllocator owner = new VectoredReadBufferAllocator(tracking)) {
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        Future<ByteBuffer> allocation = executor.submit(() -> owner.allocate(32));
        assertThat(allocationStarted.await(10, TimeUnit.SECONDS)).isTrue();
        executor.submit(owner::stopAllocating).get(5, TimeUnit.SECONDS);
        assertThat(allocation).isNotDone();
        assertThat(releases.get()).isZero();

        allowAllocation.countDown();
        ByteBuffer buffer = allocation.get(10, TimeUnit.SECONDS);
        buffer.putInt(0, 1234);
        assertThat(buffer.getInt(0)).isEqualTo(1234);
        assertThat(releases.get()).isZero();
        assertThatThrownBy(() -> owner.allocate(32))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Vectored read is no longer accepting buffer allocations");
        owner.close();
        assertThat(releases.get()).isEqualTo(1);
      } finally {
        allowAllocation.countDown();
        owner.stopAllocating();
        executor.shutdownNow();
        assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      }
    }
  }

  @Test
  void testConcurrentAllocationsAndAbortRetainEveryAcceptedOriginal() throws Exception {
    CountingAllocator delegate = new CountingAllocator();
    try (TrackingByteBufferAllocator tracking = TrackingByteBufferAllocator.wrap(delegate);
        VectoredReadBufferAllocator owner = new VectoredReadBufferAllocator(tracking)) {
      CountDownLatch start = new CountDownLatch(1);
      CountDownLatch firstAllocation = new CountDownLatch(1);
      ExecutorService executor = Executors.newFixedThreadPool(5);
      try {
        List<Future<?>> workers = new ArrayList<>();
        for (int worker = 0; worker < 4; worker++) {
          workers.add(executor.submit(() -> {
            assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
            for (int allocation = 0; allocation < 100; allocation++) {
              try {
                owner.allocate(32);
                firstAllocation.countDown();
              } catch (IllegalStateException stopped) {
                break;
              }
            }
            return null;
          }));
        }
        Future<?> abort = executor.submit(() -> {
          assertThat(firstAllocation.await(10, TimeUnit.SECONDS)).isTrue();
          owner.stopAllocating();
          return null;
        });
        start.countDown();
        for (Future<?> worker : workers) {
          worker.get(10, TimeUnit.SECONDS);
        }
        abort.get(10, TimeUnit.SECONDS);
        assertThat(delegate.allocations.get()).isPositive();
        assertThat(delegate.releases.get()).isZero();
        assertThatThrownBy(() -> owner.allocate(32))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Vectored read is no longer accepting buffer allocations");
        owner.close();
        assertThat(delegate.releases.get()).isEqualTo(delegate.allocations.get());
      } finally {
        start.countDown();
        owner.stopAllocating();
        executor.shutdownNow();
        assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      }
    }
  }

  @Test
  void testCloseAttemptsEveryReleaseEvenWhenOneFails() {
    AtomicInteger releases = new AtomicInteger();
    RuntimeException failure = new IllegalStateException("injected release failure");
    ByteBufferAllocator delegate = new HeapByteBufferAllocator() {
      @Override
      public void release(ByteBuffer buffer) {
        if (releases.incrementAndGet() == 1) {
          throw failure;
        }
      }
    };
    VectoredReadBufferAllocator owner = new VectoredReadBufferAllocator(delegate);
    owner.allocate(8);
    owner.allocate(8);
    owner.allocate(8);
    assertThatThrownBy(owner::close)
        .isInstanceOf(AutoCloseables.ParquetCloseResourceException.class)
        .hasMessage("Unable to close resource")
        .hasCauseReference(failure);
    assertThat(releases.get()).isEqualTo(3);
    owner.close();
    assertThat(releases.get()).isEqualTo(3);
  }

  private static final class CountingAllocator extends HeapByteBufferAllocator {
    private final AtomicInteger allocations = new AtomicInteger();
    private final AtomicInteger releases = new AtomicInteger();

    @Override
    public ByteBuffer allocate(int size) {
      allocations.incrementAndGet();
      return super.allocate(size);
    }

    @Override
    public void release(ByteBuffer buffer) {
      releases.incrementAndGet();
    }
  }
}
