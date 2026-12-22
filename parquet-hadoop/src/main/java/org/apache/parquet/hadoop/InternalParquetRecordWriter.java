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

import static java.lang.Math.max;
import static java.lang.Math.min;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnWriteStore;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.impl.ContentDefinedChunker;
import org.apache.parquet.column.values.bloomfilter.BloomFilterWriteStore;
import org.apache.parquet.compression.CompressionCodecFactory.BytesInputCompressor;
import org.apache.parquet.crypto.InternalFileEncryptor;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.api.WriteSupport.FinalizedWriteContext;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.util.AutoCloseables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class InternalParquetRecordWriter<T> {
  private static final Logger LOG = LoggerFactory.getLogger(InternalParquetRecordWriter.class);

  private final ParquetFileWriter parquetFileWriter;
  private final WriteSupport<T> writeSupport;
  private final MessageType schema;
  private final Map<String, String> extraMetaData;
  // The row group size requested for this writer. MemoryManager may scale this down when the
  // total allocation across all writers in the JVM exceeds its pool; rather than having
  // MemoryManager push a recomputed value into every writer on every writer added/removed
  // elsewhere (which was the O(N)-per-call bottleneck behind PARQUET-2412), this value stays
  // fixed and the effective, possibly-scaled threshold is computed on demand in
  // getRowGroupSizeThreshold().
  private final long rowGroupSizeThreshold;
  private MemoryManager memoryManager;
  private final int rowGroupRecordCountThreshold;
  private long nextRowGroupSize;
  private final Function<ColumnDescriptor, BytesInputCompressor> compressorProvider;
  private final boolean validating;
  private final ParquetProperties props;

  private boolean closed;

  private long recordCount = 0;
  private long recordCountForNextMemCheck;
  private long lastRowGroupEndPos = 0;

  private ColumnWriteStore columnStore;
  private final List<ContentDefinedChunker> contentDefinedChunkers;
  private ColumnChunkPageWriteStore pageStore;
  private BloomFilterWriteStore bloomFilterWriteStore;
  private RecordConsumer recordConsumer;

  private InternalFileEncryptor fileEncryptor;
  private int rowGroupOrdinal;
  private boolean aborted;

  /**
   * @param parquetFileWriter the file to write to
   * @param writeSupport      the class to convert incoming records
   * @param schema            the schema of the records
   * @param extraMetaData     extra meta data to write in the footer of the file
   * @param rowGroupSize      the size of a block in the file (this will be approximate)
   */
  public InternalParquetRecordWriter(
      ParquetFileWriter parquetFileWriter,
      WriteSupport<T> writeSupport,
      MessageType schema,
      Map<String, String> extraMetaData,
      long rowGroupSize,
      Function<ColumnDescriptor, BytesInputCompressor> compressorProvider,
      boolean validating,
      ParquetProperties props) {
    this.parquetFileWriter = parquetFileWriter;
    this.writeSupport = Objects.requireNonNull(writeSupport, "writeSupport cannot be null");
    this.schema = schema;
    this.extraMetaData = extraMetaData;
    this.rowGroupSizeThreshold = rowGroupSize;
    this.rowGroupRecordCountThreshold = props.getRowGroupRowCountLimit();
    this.nextRowGroupSize = rowGroupSizeThreshold;
    this.compressorProvider = compressorProvider;
    this.validating = validating;
    this.props = props;
    this.fileEncryptor = parquetFileWriter.getEncryptor();
    this.rowGroupOrdinal = 0;
    this.contentDefinedChunkers = props.isContentDefinedChunkingEnabled()
        ? ContentDefinedChunker.forColumns(schema, props.getContentDefinedChunkingOptions())
        : null;
    initStore();
    recordCountForNextMemCheck = props.getMinRowCountForPageSizeCheck();
  }

  public ParquetMetadata getFooter() {
    return parquetFileWriter.getFooter();
  }

  private void initStore() {
    ColumnChunkPageWriteStore columnChunkPageWriteStore = ColumnChunkPageWriteStore.builder()
        .withCompressorProvider(compressorProvider)
        .withSchema(schema)
        .withAllocator(props.getAllocator())
        .withColumnIndexTruncateLength(props.getColumnIndexTruncateLength())
        .withPageWriteChecksumEnabled(props.getPageWriteChecksumEnabled())
        .withFileEncryptor(fileEncryptor)
        .withRowGroupOrdinal(rowGroupOrdinal)
        .build();
    pageStore = columnChunkPageWriteStore;
    bloomFilterWriteStore = columnChunkPageWriteStore;

    columnStore = props.newColumnWriteStore(schema, pageStore, bloomFilterWriteStore, contentDefinedChunkers);
    MessageColumnIO columnIO = new ColumnIOFactory(validating).getColumnIO(schema);
    this.recordConsumer = columnIO.getRecordWriter(columnStore);
    writeSupport.prepareForWrite(recordConsumer);
  }

  public void close() throws IOException, InterruptedException {
    if (!closed) {
      try {
        if (aborted) {
          parquetFileWriter.abort();
          return;
        }
        flushRowGroupToStore();
        FinalizedWriteContext finalWriteContext = writeSupport.finalizeWrite();
        Map<String, String> finalMetadata = new HashMap<String, String>(extraMetaData);
        String modelName = writeSupport.getName();
        if (modelName != null) {
          finalMetadata.put(ParquetWriter.OBJECT_MODEL_NAME_PROP, modelName);
        }
        finalMetadata.putAll(finalWriteContext.getExtraMetaData());
        parquetFileWriter.end(finalMetadata);
        lastRowGroupEndPos = parquetFileWriter.getPos();
      } catch (Throwable t) {
        parquetFileWriter.abort();
        throw t;
      } finally {
        AutoCloseables.uncheckedClose(columnStore, pageStore, bloomFilterWriteStore, parquetFileWriter);
        closed = true;
      }
    }
  }

  public void write(T value) throws IOException, InterruptedException {
    if (aborted) {
      throw new IOException("Writer has been aborted due to a previous error and cannot accept further writes");
    }
    try {
      writeSupport.write(value);
      ++recordCount;
      checkBlockSizeReached();
    } catch (Throwable t) {
      aborted = true;
      throw t;
    }
  }

  /**
   * @return the total size of data written to the file and buffered in memory
   */
  public long getDataSize() {
    return lastRowGroupEndPos + (columnStore == null ? 0 : columnStore.getBufferedSize());
  }

  /**
   * @return the record count of the current row group at which the buffered size will be checked again
   */
  long getRecordCountForNextMemCheck() {
    return recordCountForNextMemCheck;
  }

  private void checkBlockSizeReached() throws IOException {
    if (recordCount >= rowGroupRecordCountThreshold) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("record count reaches threshold: flushing {} records to disk.", recordCount);
      }
      flushRowGroupToStore();
      initStore();
      recordCountForNextMemCheck = min(
          max(props.getMinRowCountForPageSizeCheck(), recordCount / 2),
          props.getMaxRowCountForPageSizeCheck());
      this.lastRowGroupEndPos = parquetFileWriter.getPos();
    } else if (recordCount >= recordCountForNextMemCheck) {
      // checking the memory size is relatively expensive, so let's not do it for every record.
      long memSize = columnStore.getBufferedSize();
      long recordSize = memSize / recordCount;
      // flush the row group if it is within ~2 records of the limit
      // it is much better to be slightly under size than to be over at all
      if (memSize > (nextRowGroupSize - 2 * recordSize)) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("mem size {} > {}: flushing {} records to disk.", memSize, nextRowGroupSize, recordCount);
        }
        flushRowGroupToStore();
        initStore();
        recordCountForNextMemCheck = min(
            max(props.getMinRowCountForPageSizeCheck(), recordCount / 2),
            props.getMaxRowCountForPageSizeCheck());
        this.lastRowGroupEndPos = parquetFileWriter.getPos();
      } else {
        recordCountForNextMemCheck = nextMemCheck(recordCount, recordSize, nextRowGroupSize, props);
        if (LOG.isDebugEnabled()) {
          LOG.debug("Checked mem at {} will check again at: {}", recordCount, recordCountForNextMemCheck);
        }
      }
    }
  }

  /**
   * Estimates the record count at which the buffered size should be checked again: halfway to the number of records
   * that fit in the row group, at least the minimum and at most the maximum row count for a size check ahead.
   * <p>
   * The estimate is computed in floating point. Records smaller than a byte on average have a {@code recordSize} of
   * 0, and the estimated number of records is then infinite: it must saturate, not overflow to a negative value that
   * would make the writer check the buffered size after every record.
   *
   * @param recordCount  the number of records written to the current row group
   * @param recordSize   the average size of the records written so far, in bytes
   * @param rowGroupSize the target size of the row group, in bytes
   * @param props        the properties providing the minimum and maximum row count for a size check
   * @return the record count at which to check the buffered size again
   */
  static long nextMemCheck(long recordCount, long recordSize, long rowGroupSize, ParquetProperties props) {
    double estimatedRowGroupRecordCount = rowGroupSize / (double) recordSize; // infinite if recordSize is 0
    long halfway = (long) ((recordCount + estimatedRowGroupRecordCount) / 2); // saturates at Long.MAX_VALUE
    return min(
        max(props.getMinRowCountForPageSizeCheck(), halfway),
        recordCount + props.getMaxRowCountForPageSizeCheck()); // will not look more than max records ahead
  }

  private void flushRowGroupToStore() throws IOException {
    try {
      recordConsumer.flush();
      LOG.debug("Flushing mem columnStore to file. allocated memory: {}", columnStore.getAllocatedSize());
      if (columnStore.getAllocatedSize() > (3 * getRowGroupSizeThreshold())) {
        LOG.warn("Too much memory used: {}", columnStore.memUsageString());
      }

      if (recordCount > 0) {
        rowGroupOrdinal++;
        parquetFileWriter.startBlock(recordCount);
        columnStore.flush();
        pageStore.flushToFileWriter(parquetFileWriter);
        recordCount = 0;
        parquetFileWriter.endBlock();
        this.nextRowGroupSize = Math.min(parquetFileWriter.getNextRowGroupSize(), getRowGroupSizeThreshold());
      }
    } finally {
      AutoCloseables.uncheckedClose(columnStore, pageStore, bloomFilterWriteStore);
      columnStore = null;
      pageStore = null;
      bloomFilterWriteStore = null;
    }
  }

  void setMemoryManager(MemoryManager memoryManager) {
    this.memoryManager = memoryManager;
  }

  /**
   * @return the row group size requested at construction, scaled down by the owning
   * MemoryManager's current scale factor if one is attached.
   */
  long getRowGroupSizeThreshold() {
    return memoryManager == null
        ? rowGroupSizeThreshold
        : (long) Math.floor(rowGroupSizeThreshold * memoryManager.getScale());
  }

  MessageType getSchema() {
    return this.schema;
  }
}
