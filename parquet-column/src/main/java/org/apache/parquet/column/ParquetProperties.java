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
package org.apache.parquet.column;

import static org.apache.parquet.bytes.BytesUtils.getWidthFromMaxInt;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.Set;
import java.util.StringJoiner;
import org.apache.parquet.Preconditions;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.bytes.CapacityByteArrayOutputStream;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.impl.ColumnWriteStoreV1;
import org.apache.parquet.column.impl.ColumnWriteStoreV2;
import org.apache.parquet.column.impl.ContentDefinedChunker;
import org.apache.parquet.column.page.PageWriteStore;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.alp.AlpConfig;
import org.apache.parquet.column.values.bitpacking.DevNullValuesWriter;
import org.apache.parquet.column.values.bloomfilter.BloomFilterWriteStore;
import org.apache.parquet.column.values.factory.DefaultValuesWriterFactory;
import org.apache.parquet.column.values.factory.ValuesWriterFactory;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridValuesWriter;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

/**
 * This class represents all the configurable Parquet properties.
 */
public class ParquetProperties {

  public static final int DEFAULT_PAGE_SIZE = 1024 * 1024;
  public static final int DEFAULT_DICTIONARY_PAGE_SIZE = DEFAULT_PAGE_SIZE;
  public static final boolean DEFAULT_IS_DICTIONARY_ENABLED = true;
  public static final boolean DEFAULT_IS_BYTE_STREAM_SPLIT_ENABLED = false;
  public static final boolean DEFAULT_IS_PFOR_ENABLED = false;
  public static final boolean DEFAULT_IS_PFOR_DELTA_ENABLED = true;
  public static final boolean DEFAULT_IS_PFOR_FASTLANES_DELTA_ENABLED = false;
  public static final WriterVersion DEFAULT_WRITER_VERSION = WriterVersion.PARQUET_1_0;
  public static final boolean DEFAULT_ESTIMATE_ROW_COUNT_FOR_PAGE_SIZE_CHECK = true;
  public static final int DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK = 100;
  public static final int DEFAULT_MAXIMUM_RECORD_COUNT_FOR_CHECK = 10000;
  public static final int DEFAULT_PAGE_VALUE_COUNT_THRESHOLD = Integer.MAX_VALUE / 2;
  public static final int DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH = 64;
  public static final int DEFAULT_STATISTICS_TRUNCATE_LENGTH = Integer.MAX_VALUE;
  public static final int DEFAULT_ROW_GROUP_ROW_COUNT_LIMIT = Integer.MAX_VALUE;
  public static final int DEFAULT_PAGE_ROW_COUNT_LIMIT = 20_000;
  public static final int DEFAULT_MAX_BLOOM_FILTER_BYTES = 1024 * 1024;
  public static final boolean DEFAULT_BLOOM_FILTER_ENABLED = false;
  public static final double DEFAULT_BLOOM_FILTER_FPP = 0.01;
  public static final boolean DEFAULT_ADAPTIVE_BLOOM_FILTER_ENABLED = false;
  public static final int DEFAULT_BLOOM_FILTER_CANDIDATES_NUMBER = 5;
  public static final boolean DEFAULT_STATISTICS_ENABLED = true;
  public static final boolean DEFAULT_SIZE_STATISTICS_ENABLED = true;

  public static final boolean DEFAULT_PAGE_WRITE_CHECKSUM_ENABLED = true;

  /**
   * @deprecated This shared instance can cause thread safety issues when used by multiple builders concurrently.
   * Use {@code new DefaultValuesWriterFactory()} instead to create individual instances.
   */
  @Deprecated
  public static final ValuesWriterFactory DEFAULT_VALUES_WRITER_FACTORY = new DefaultValuesWriterFactory();

  private static final int MIN_SLAB_SIZE = 64;

  private enum ByteStreamSplitMode {
    NONE,
    FLOATING_POINT,
    EXTENDED
  }

  public enum WriterVersion {
    PARQUET_1_0("v1"),
    PARQUET_2_0("v2");

    private final String shortName;

    WriterVersion(String shortname) {
      this.shortName = shortname;
    }

    public static WriterVersion fromString(String name) {
      for (WriterVersion v : WriterVersion.values()) {
        if (v.shortName.equals(name)) {
          return v;
        }
      }
      // Throws IllegalArgumentException if name does not exact match with enum name
      return WriterVersion.valueOf(name);
    }
  }

  private final int initialSlabSize;
  private final int pageSizeThreshold;
  private final int pageValueCountThreshold;
  private final int dictionaryPageSizeThreshold;
  private final WriterVersion writerVersion;
  private final ColumnProperty<Boolean> dictionaryEnabled;
  private final int minRowCountForPageSizeCheck;
  private final int maxRowCountForPageSizeCheck;
  private final boolean estimateNextSizeCheck;
  private final ByteBufferAllocator allocator;
  private final ValuesWriterFactory valuesWriterFactory;
  private final int columnIndexTruncateLength;
  private final int statisticsTruncateLength;
  private final boolean statisticsEnabled;
  private final boolean sizeStatisticsEnabled;

  // The expected NDV (number of distinct values) for each columns
  private final ColumnProperty<Long> bloomFilterNDVs;
  private final ColumnProperty<Double> bloomFilterFPPs;
  private final int maxBloomFilterBytes;
  private final ColumnProperty<Boolean> bloomFilterEnabled;
  private final ColumnProperty<Boolean> adaptiveBloomFilterEnabled;
  private final ColumnProperty<Integer> numBloomFilterCandidates;
  private final int rowGroupRowCountLimit;
  private final int pageRowCountLimit;
  private final boolean pageWriteChecksumEnabled;
  private final ColumnProperty<ByteStreamSplitMode> byteStreamSplitEnabled;
  private final ColumnProperty<AlpConfig> alp;
  private final ColumnProperty<Boolean> pforEnabled;
  private final ColumnProperty<Boolean> pforDeltaEnabled;
  private final ColumnProperty<Boolean> pforFastLanesDeltaEnabled;
  private final Map<String, String> extraMetaData;
  private final ColumnProperty<Boolean> statistics;
  private final ColumnProperty<Boolean> sizeStatistics;
  private final ColumnProperty<CompressionCodecName> columnCodecs;
  private final ColumnProperty<Integer> columnCompressionLevels;
  private final ContentDefinedChunkingOptions contentDefinedChunking;

  private ParquetProperties(Builder builder) {
    this.pageSizeThreshold = builder.pageSize;
    this.pageValueCountThreshold = builder.pageValueCountThreshold;
    this.initialSlabSize =
        CapacityByteArrayOutputStream.initialSlabSizeHeuristic(MIN_SLAB_SIZE, pageSizeThreshold, 10);
    this.dictionaryPageSizeThreshold = builder.dictPageSize;
    this.writerVersion = builder.writerVersion;
    this.dictionaryEnabled = builder.enableDict.build();
    this.minRowCountForPageSizeCheck = builder.minRowCountForPageSizeCheck;
    this.maxRowCountForPageSizeCheck = builder.maxRowCountForPageSizeCheck;
    this.estimateNextSizeCheck = builder.estimateNextSizeCheck;
    this.allocator = builder.allocator;

    this.valuesWriterFactory = builder.valuesWriterFactory;
    this.columnIndexTruncateLength = builder.columnIndexTruncateLength;
    this.statisticsTruncateLength = builder.statisticsTruncateLength;
    this.statisticsEnabled = builder.statisticsEnabled;
    this.sizeStatisticsEnabled = builder.sizeStatisticsEnabled;
    this.bloomFilterNDVs = builder.bloomFilterNDVs.build();
    this.bloomFilterFPPs = builder.bloomFilterFPPs.build();
    this.bloomFilterEnabled = builder.bloomFilterEnabled.build();
    this.maxBloomFilterBytes = builder.maxBloomFilterBytes;
    this.adaptiveBloomFilterEnabled = builder.adaptiveBloomFilterEnabled.build();
    this.numBloomFilterCandidates = builder.numBloomFilterCandidates.build();
    this.rowGroupRowCountLimit = builder.rowGroupRowCountLimit;
    this.pageRowCountLimit = builder.pageRowCountLimit;
    this.pageWriteChecksumEnabled = builder.pageWriteChecksumEnabled;
    this.byteStreamSplitEnabled = builder.byteStreamSplitEnabled.build();
    this.alp = builder.alp.build();
    this.pforEnabled = builder.pforEnabled.build();
    this.pforDeltaEnabled = builder.pforDeltaEnabled.build();
    this.pforFastLanesDeltaEnabled = builder.pforFastLanesDeltaEnabled.build();
    this.extraMetaData = builder.extraMetaData;
    this.statistics = builder.statistics.build();
    this.sizeStatistics = builder.sizeStatistics.build();
    this.columnCodecs = builder.columnCodecs.build();
    this.columnCompressionLevels = builder.columnCompressionLevels.build();
    this.contentDefinedChunking = builder.contentDefinedChunking;
  }

  public static Builder builder() {
    return new Builder();
  }

  public static Builder copy(ParquetProperties toCopy) {
    return new Builder(toCopy);
  }

  public ValuesWriter newRepetitionLevelWriter(ColumnDescriptor path) {
    return newColumnDescriptorValuesWriter(path.getMaxRepetitionLevel());
  }

  public ValuesWriter newDefinitionLevelWriter(ColumnDescriptor path) {
    return newColumnDescriptorValuesWriter(path.getMaxDefinitionLevel());
  }

  private ValuesWriter newColumnDescriptorValuesWriter(int maxLevel) {
    if (maxLevel == 0) {
      return new DevNullValuesWriter();
    } else {
      return new RunLengthBitPackingHybridValuesWriter(
          getWidthFromMaxInt(maxLevel), MIN_SLAB_SIZE, pageSizeThreshold, allocator);
    }
  }

  public RunLengthBitPackingHybridEncoder newRepetitionLevelEncoder(ColumnDescriptor path) {
    return newLevelEncoder(path.getMaxRepetitionLevel());
  }

  public RunLengthBitPackingHybridEncoder newDefinitionLevelEncoder(ColumnDescriptor path) {
    return newLevelEncoder(path.getMaxDefinitionLevel());
  }

  private RunLengthBitPackingHybridEncoder newLevelEncoder(int maxLevel) {
    return new RunLengthBitPackingHybridEncoder(
        getWidthFromMaxInt(maxLevel), MIN_SLAB_SIZE, pageSizeThreshold, allocator);
  }

  public ValuesWriter newValuesWriter(ColumnDescriptor path) {
    return valuesWriterFactory.newValuesWriter(path);
  }

  public int getPageSizeThreshold() {
    return pageSizeThreshold;
  }

  public int getPageValueCountThreshold() {
    return pageValueCountThreshold;
  }

  public int getInitialSlabSize() {
    return initialSlabSize;
  }

  public int getDictionaryPageSizeThreshold() {
    return dictionaryPageSizeThreshold;
  }

  public WriterVersion getWriterVersion() {
    return writerVersion;
  }

  @Deprecated
  public boolean isEnableDictionary() {
    return dictionaryEnabled.getDefaultValue();
  }

  public boolean isDictionaryEnabled(ColumnDescriptor column) {
    return dictionaryEnabled.getValue(column);
  }

  @Deprecated()
  public boolean isByteStreamSplitEnabled() {
    return byteStreamSplitEnabled.getDefaultValue() != ByteStreamSplitMode.NONE;
  }

  public boolean isByteStreamSplitEnabled(ColumnDescriptor column) {
    return switch (column.getPrimitiveType().getPrimitiveTypeName()) {
      case FLOAT, DOUBLE -> byteStreamSplitEnabled.getValue(column) != ByteStreamSplitMode.NONE;
      case INT32, INT64, FIXED_LEN_BYTE_ARRAY ->
        byteStreamSplitEnabled.getValue(column) == ByteStreamSplitMode.EXTENDED;
      default -> false;
    };
  }

  /**
   * Get the ALP configuration for the given column. ALP encoding is only supported for FLOAT and
   * DOUBLE types, so any other type is never ALP encoded.
   *
   * @param column the column descriptor
   * @return the ALP configuration for this column, or null if the column is not ALP encoded
   */
  public AlpConfig getAlpConfig(ColumnDescriptor column) {
    switch (column.getPrimitiveType().getPrimitiveTypeName()) {
      case FLOAT:
      case DOUBLE:
        return alp.getValue(column);
      default:
        return null;
    }
  }

  /**
   * Check if ALP encoding is enabled for the given column.
   *
   * @param column the column descriptor
   * @return true if ALP encoding is enabled for this column
   */
  public boolean isAlpEnabled(ColumnDescriptor column) {
    return getAlpConfig(column) != null;
  }

  /**
   * Check if PFOR encoding is enabled for the given column.
   * PFOR encoding is only supported for INT32 and INT64 types.
   *
   * @param column the column descriptor
   * @return true if PFOR encoding is enabled for this column
   */
  public boolean isPforEnabled(ColumnDescriptor column) {
    switch (column.getPrimitiveType().getPrimitiveTypeName()) {
      case INT32:
      case INT64:
        return pforEnabled.getValue(column);
      default:
        return false;
    }
  }

  /**
   * Check whether a PFOR writer may encode a vector as the differences between its
   * successive values. Only consulted where PFOR itself is enabled.
   *
   * @param column the column descriptor
   * @return true if the PFOR delta mode is enabled for this column
   */
  public boolean isPforDeltaEnabled(ColumnDescriptor column) {
    return pforDeltaEnabled.getValue(column);
  }

  /**
   * Check whether a PFOR writer stores its delta vectors in FastLanes' FL_ORDER. Only consulted
   * where PFOR and its delta mode are enabled.
   *
   * @param column the column descriptor
   * @return true if the PFOR delta vectors of this column are stored in FL_ORDER
   */
  public boolean isPforFastLanesDeltaEnabled(ColumnDescriptor column) {
    return pforFastLanesDeltaEnabled.getValue(column);
  }

  public ByteBufferAllocator getAllocator() {
    return allocator;
  }

  /**
   * Checks the ALP configuration against the schema it will be used with. ALP only applies to FLOAT
   * and DOUBLE columns, and a column cannot be both ALP and BYTE_STREAM_SPLIT encoded, so rather
   * than silently picking one, both cases are rejected before anything is written.
   *
   * @param schema the schema being written
   * @throws IllegalArgumentException if a column is misconfigured
   */
  private void validateAlp(MessageType schema) {
    Set<ColumnPath> alpColumns = alp.getColumnPaths();
    if (alp.getDefaultValue() == null && alpColumns.isEmpty()) {
      return;
    }

    for (ColumnDescriptor column : schema.getColumns()) {
      ColumnPath path = ColumnPath.get(column.getPath());
      PrimitiveTypeName type = column.getPrimitiveType().getPrimitiveTypeName();

      boolean enabledExplicitly = alpColumns.contains(path) && alp.getValue(path) != null;
      if (enabledExplicitly && type != PrimitiveTypeName.FLOAT && type != PrimitiveTypeName.DOUBLE) {
        throw new IllegalArgumentException("ALP encoding is enabled for column " + path.toDotString()
            + " of type " + type + ", but ALP only supports FLOAT and DOUBLE columns");
      }

      if (isAlpEnabled(column) && isByteStreamSplitEnabled(column)) {
        throw new IllegalArgumentException(
            "Column " + path.toDotString()
                + " has both ALP and BYTE_STREAM_SPLIT encoding enabled, but a column can only use one of them");
      }
    }
  }

  /**
   * Checks the PFOR configuration against the schema it will be used with. PFOR only applies to
   * INT32 and INT64 columns, and a column cannot be both PFOR and BYTE_STREAM_SPLIT encoded, so
   * both cases are rejected before anything is written.
   *
   * @param schema the schema being written
   * @throws IllegalArgumentException if a column is misconfigured
   */
  private void validatePfor(MessageType schema) {
    Set<ColumnPath> pforColumns = pforEnabled.getColumnPaths();
    if (!pforEnabled.getDefaultValue() && pforColumns.isEmpty()) {
      return;
    }

    for (ColumnDescriptor column : schema.getColumns()) {
      ColumnPath path = ColumnPath.get(column.getPath());
      PrimitiveTypeName type = column.getPrimitiveType().getPrimitiveTypeName();

      boolean enabledExplicitly = pforColumns.contains(path) && pforEnabled.getValue(path);
      if (enabledExplicitly && type != PrimitiveTypeName.INT32 && type != PrimitiveTypeName.INT64) {
        throw new IllegalArgumentException("PFOR encoding is enabled for column " + path.toDotString()
            + " of type " + type + ", but PFOR only supports INT32 and INT64 columns");
      }

      if (isPforEnabled(column) && isByteStreamSplitEnabled(column)) {
        throw new IllegalArgumentException(
            "Column " + path.toDotString()
                + " has both PFOR and BYTE_STREAM_SPLIT encoding enabled, but a column can only use one of them");
      }
    }
  }

  /** Renders the ALP property, showing "off" rather than "null" wherever ALP is not configured. */
  private String alpToString() {
    AlpConfig defaultConfig = alp.getDefaultValue();
    String rendered = defaultConfig == null ? "off" : defaultConfig.toString();

    Set<ColumnPath> columns = alp.getColumnPaths();
    if (columns.isEmpty()) {
      return rendered;
    }

    StringJoiner perColumn = new StringJoiner(", ", " {", "}");
    for (ColumnPath column : columns) {
      AlpConfig columnConfig = alp.getValue(column);
      perColumn.add(column.toDotString() + "=" + (columnConfig == null ? "off" : columnConfig));
    }
    return rendered + perColumn;
  }

  public ColumnWriteStore newColumnWriteStore(MessageType schema, PageWriteStore pageStore) {
    validateAlp(schema);
    validatePfor(schema);
    return switch (writerVersion) {
      case PARQUET_1_0 -> new ColumnWriteStoreV1(schema, pageStore, this);
      case PARQUET_2_0 -> new ColumnWriteStoreV2(schema, pageStore, this);
      default -> throw new IllegalArgumentException("unknown version " + writerVersion);
    };
  }

  public ColumnWriteStore newColumnWriteStore(
      MessageType schema, PageWriteStore pageStore, BloomFilterWriteStore bloomFilterWriteStore) {
    validateAlp(schema);
    validatePfor(schema);
    return switch (writerVersion) {
      case PARQUET_1_0 -> new ColumnWriteStoreV1(schema, pageStore, bloomFilterWriteStore, this);
      case PARQUET_2_0 -> new ColumnWriteStoreV2(schema, pageStore, bloomFilterWriteStore, this);
      default -> throw new IllegalArgumentException("unknown version " + writerVersion);
    };
  }

  /**
   * The column write store of a row group, continuing the chunking of the file's earlier
   * row groups. Required with content defined chunking.
   *
   * @param schema the schema of the row group
   * @param pageStore the page store of the row group
   * @param bloomFilterWriteStore the bloom filter store of the row group
   * @param chunkers the file's {@link ContentDefinedChunker#forColumns chunkers}, or {@code null}
   *     without content defined chunking
   * @return the column write store
   */
  public ColumnWriteStore newColumnWriteStore(
      MessageType schema,
      PageWriteStore pageStore,
      BloomFilterWriteStore bloomFilterWriteStore,
      List<ContentDefinedChunker> chunkers) {
    validateAlp(schema);
    validatePfor(schema);
    return switch (writerVersion) {
      case PARQUET_1_0 -> new ColumnWriteStoreV1(schema, pageStore, bloomFilterWriteStore, this, chunkers);
      case PARQUET_2_0 -> new ColumnWriteStoreV2(schema, pageStore, bloomFilterWriteStore, this, chunkers);
      default -> throw new IllegalArgumentException("unknown version " + writerVersion);
    };
  }

  public int getMinRowCountForPageSizeCheck() {
    return minRowCountForPageSizeCheck;
  }

  public int getMaxRowCountForPageSizeCheck() {
    return maxRowCountForPageSizeCheck;
  }

  public ValuesWriterFactory getValuesWriterFactory() {
    return valuesWriterFactory;
  }

  public int getColumnIndexTruncateLength() {
    return columnIndexTruncateLength;
  }

  public int getStatisticsTruncateLength() {
    return statisticsTruncateLength;
  }

  public boolean estimateNextSizeCheck() {
    return estimateNextSizeCheck;
  }

  public int getRowGroupRowCountLimit() {
    return rowGroupRowCountLimit;
  }

  public boolean isContentDefinedChunkingEnabled() {
    return contentDefinedChunking != null;
  }

  public ContentDefinedChunkingOptions getContentDefinedChunkingOptions() {
    return contentDefinedChunking;
  }

  public int getPageRowCountLimit() {
    return pageRowCountLimit;
  }

  public boolean getPageWriteChecksumEnabled() {
    return pageWriteChecksumEnabled;
  }

  public OptionalLong getBloomFilterNDV(ColumnDescriptor column) {
    Long ndv = bloomFilterNDVs.getValue(column);
    return ndv == null ? OptionalLong.empty() : OptionalLong.of(ndv);
  }

  public OptionalDouble getBloomFilterFPP(ColumnDescriptor column) {
    Double fpp = bloomFilterFPPs.getValue(column);
    return fpp == null ? OptionalDouble.empty() : OptionalDouble.of(fpp);
  }

  public boolean isBloomFilterEnabled(ColumnDescriptor column) {
    return bloomFilterEnabled.getValue(column);
  }

  public int getMaxBloomFilterBytes() {
    return maxBloomFilterBytes;
  }

  public boolean getAdaptiveBloomFilterEnabled(ColumnDescriptor column) {
    return adaptiveBloomFilterEnabled.getValue(column);
  }

  public int getBloomFilterCandidatesCount(ColumnDescriptor column) {
    return numBloomFilterCandidates.getValue(column);
  }

  public Map<String, String> getExtraMetaData() {
    return extraMetaData;
  }

  public boolean getStatisticsEnabled(ColumnDescriptor column) {
    // First check column-specific setting
    Boolean columnSetting = statistics.getValue(column);
    if (columnSetting != null) {
      return columnSetting;
    }
    // Fall back to global setting
    return statisticsEnabled;
  }

  public boolean getSizeStatisticsEnabled(ColumnDescriptor column) {
    Boolean columnSetting = sizeStatistics.getValue(column);
    if (columnSetting != null) {
      return columnSetting;
    }
    return sizeStatisticsEnabled;
  }

  /**
   * Returns the compression codec configured for the given column, or {@code null} if no
   * column-specific codec has been set (the caller should fall back to the job-level codec).
   *
   * @param column the column descriptor
   * @return the per-column codec, or {@code null} if not set
   */
  public CompressionCodecName getColumnCodec(ColumnDescriptor column) {
    return columnCodecs.getValue(column);
  }

  /**
   * Returns the compression level configured for the given column, or {@code null} if no
   * column-specific level has been set.
   *
   * @param column the column descriptor
   * @return the per-column compression level, or {@code null} if not set
   */
  public Integer getColumnCompressionLevel(ColumnDescriptor column) {
    return columnCompressionLevels.getValue(column);
  }

  @Override
  public String toString() {
    String result = "Parquet page size to " + getPageSizeThreshold() + '\n'
        + "Parquet dictionary page size to " + getDictionaryPageSizeThreshold() + '\n'
        + "Dictionary is " + dictionaryEnabled + '\n'
        + "Writer version is: " + getWriterVersion() + '\n'
        + "Page size checking is: " + (estimateNextSizeCheck() ? "estimated" : "constant") + '\n'
        + "Min row count for page size check is: " + getMinRowCountForPageSizeCheck() + '\n'
        + "Max row count for page size check is: " + getMaxRowCountForPageSizeCheck() + '\n'
        + "Truncate length for column indexes is: " + getColumnIndexTruncateLength() + '\n'
        + "Truncate length for statistics min/max  is: " + getStatisticsTruncateLength() + '\n'
        + "Bloom filter enabled: " + bloomFilterEnabled + '\n'
        + "Max Bloom filter size for a column is " + getMaxBloomFilterBytes() + '\n'
        + "Bloom filter expected number of distinct values are: " + bloomFilterNDVs + '\n'
        + "Bloom filter false positive probabilities are: " + bloomFilterFPPs + '\n'
        + "Page row count limit to " + getPageRowCountLimit() + '\n'
        + "Content defined chunking is: "
        + (contentDefinedChunking != null
            ? contentDefinedChunking.getMinChunkSize() + " to " + contentDefinedChunking.getMaxChunkSize()
                + " bytes, normalization level " + contentDefinedChunking.getNormLevel()
            : "off")
        + '\n'
        + "Writing page checksums is: " + (getPageWriteChecksumEnabled() ? "on" : "off") + '\n'
        + "Statistics enabled: " + statisticsEnabled + '\n'
        + "Size statistics enabled: " + sizeStatisticsEnabled + '\n'
        + "ALP: " + alpToString() + '\n'
        + "PFOR enabled: " + pforEnabled + '\n'
        + "PFOR delta enabled: " + pforDeltaEnabled + '\n'
        + "PFOR FastLanes delta enabled: " + pforFastLanesDeltaEnabled;
    String perColumn = "";
    if (!columnCodecs.toString().equals(Objects.toString(columnCodecs.getDefaultValue()))) {
      perColumn = "Per-column codecs: " + columnCodecs;
    }
    if (!columnCompressionLevels.toString().equals(Objects.toString(columnCompressionLevels.getDefaultValue()))) {
      perColumn += perColumn.isEmpty() ? "Per-column compression levels: " : ", compression levels: ";
      perColumn += columnCompressionLevels;
    }
    if (!perColumn.isEmpty()) {
      result += '\n' + perColumn;
    }
    return result;
  }

  public static class Builder {
    private int pageSize = DEFAULT_PAGE_SIZE;
    private int dictPageSize = DEFAULT_DICTIONARY_PAGE_SIZE;
    private final ColumnProperty.Builder<Boolean> enableDict;
    private WriterVersion writerVersion = DEFAULT_WRITER_VERSION;
    private int minRowCountForPageSizeCheck = DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK;
    private int maxRowCountForPageSizeCheck = DEFAULT_MAXIMUM_RECORD_COUNT_FOR_CHECK;
    private int pageValueCountThreshold = DEFAULT_PAGE_VALUE_COUNT_THRESHOLD;
    private boolean estimateNextSizeCheck = DEFAULT_ESTIMATE_ROW_COUNT_FOR_PAGE_SIZE_CHECK;
    private ByteBufferAllocator allocator = new HeapByteBufferAllocator();
    private ValuesWriterFactory valuesWriterFactory = new DefaultValuesWriterFactory();
    private int columnIndexTruncateLength = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH;
    private int statisticsTruncateLength = DEFAULT_STATISTICS_TRUNCATE_LENGTH;
    private boolean statisticsEnabled = DEFAULT_STATISTICS_ENABLED;
    private boolean sizeStatisticsEnabled = DEFAULT_SIZE_STATISTICS_ENABLED;
    private final ColumnProperty.Builder<Long> bloomFilterNDVs;
    private final ColumnProperty.Builder<Double> bloomFilterFPPs;
    private int maxBloomFilterBytes = DEFAULT_MAX_BLOOM_FILTER_BYTES;
    private final ColumnProperty.Builder<Boolean> adaptiveBloomFilterEnabled;
    private final ColumnProperty.Builder<Integer> numBloomFilterCandidates;
    private final ColumnProperty.Builder<Boolean> bloomFilterEnabled;
    private int rowGroupRowCountLimit = DEFAULT_ROW_GROUP_ROW_COUNT_LIMIT;
    private int pageRowCountLimit = DEFAULT_PAGE_ROW_COUNT_LIMIT;
    private boolean pageWriteChecksumEnabled = DEFAULT_PAGE_WRITE_CHECKSUM_ENABLED;
    private final ColumnProperty.Builder<ByteStreamSplitMode> byteStreamSplitEnabled;
    private final ColumnProperty.Builder<AlpConfig> alp;
    private final ColumnProperty.Builder<Boolean> pforEnabled;
    private final ColumnProperty.Builder<Boolean> pforDeltaEnabled;
    private final ColumnProperty.Builder<Boolean> pforFastLanesDeltaEnabled;
    private Map<String, String> extraMetaData = new HashMap<>();
    private final ColumnProperty.Builder<Boolean> statistics;
    private final ColumnProperty.Builder<Boolean> sizeStatistics;
    private final ColumnProperty.Builder<CompressionCodecName> columnCodecs;
    private final ColumnProperty.Builder<Integer> columnCompressionLevels;
    private ContentDefinedChunkingOptions contentDefinedChunking;

    private Builder() {
      enableDict = ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_IS_DICTIONARY_ENABLED);
      byteStreamSplitEnabled = ColumnProperty.<ByteStreamSplitMode>builder()
          .withDefaultValue(
              DEFAULT_IS_BYTE_STREAM_SPLIT_ENABLED
                  ? ByteStreamSplitMode.FLOATING_POINT
                  : ByteStreamSplitMode.NONE);
      alp = ColumnProperty.<AlpConfig>builder().withDefaultValue(null);
      pforEnabled = ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_IS_PFOR_ENABLED);
      pforDeltaEnabled = ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_IS_PFOR_DELTA_ENABLED);
      pforFastLanesDeltaEnabled =
          ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_IS_PFOR_FASTLANES_DELTA_ENABLED);
      bloomFilterEnabled = ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_BLOOM_FILTER_ENABLED);
      bloomFilterNDVs = ColumnProperty.<Long>builder().withDefaultValue(null);
      bloomFilterFPPs = ColumnProperty.<Double>builder().withDefaultValue(DEFAULT_BLOOM_FILTER_FPP);
      adaptiveBloomFilterEnabled =
          ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_ADAPTIVE_BLOOM_FILTER_ENABLED);
      numBloomFilterCandidates =
          ColumnProperty.<Integer>builder().withDefaultValue(DEFAULT_BLOOM_FILTER_CANDIDATES_NUMBER);
      statistics = ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_STATISTICS_ENABLED);
      sizeStatistics = ColumnProperty.<Boolean>builder().withDefaultValue(DEFAULT_SIZE_STATISTICS_ENABLED);
      columnCodecs = ColumnProperty.<CompressionCodecName>builder().withDefaultValue(null);
      columnCompressionLevels = ColumnProperty.<Integer>builder().withDefaultValue(null);
    }

    private Builder(ParquetProperties toCopy) {
      this.pageSize = toCopy.pageSizeThreshold;
      this.enableDict = ColumnProperty.builder(toCopy.dictionaryEnabled);
      this.dictPageSize = toCopy.dictionaryPageSizeThreshold;
      this.writerVersion = toCopy.writerVersion;
      this.minRowCountForPageSizeCheck = toCopy.minRowCountForPageSizeCheck;
      this.maxRowCountForPageSizeCheck = toCopy.maxRowCountForPageSizeCheck;
      this.estimateNextSizeCheck = toCopy.estimateNextSizeCheck;
      this.valuesWriterFactory = toCopy.valuesWriterFactory;
      this.allocator = toCopy.allocator;
      this.pageValueCountThreshold = toCopy.pageValueCountThreshold;
      this.pageRowCountLimit = toCopy.pageRowCountLimit;
      this.rowGroupRowCountLimit = toCopy.rowGroupRowCountLimit;
      this.columnIndexTruncateLength = toCopy.columnIndexTruncateLength;
      this.statisticsTruncateLength = toCopy.statisticsTruncateLength;
      this.pageWriteChecksumEnabled = toCopy.pageWriteChecksumEnabled;
      this.bloomFilterNDVs = ColumnProperty.builder(toCopy.bloomFilterNDVs);
      this.bloomFilterFPPs = ColumnProperty.builder(toCopy.bloomFilterFPPs);
      this.bloomFilterEnabled = ColumnProperty.builder(toCopy.bloomFilterEnabled);
      this.adaptiveBloomFilterEnabled = ColumnProperty.builder(toCopy.adaptiveBloomFilterEnabled);
      this.numBloomFilterCandidates = ColumnProperty.builder(toCopy.numBloomFilterCandidates);
      this.maxBloomFilterBytes = toCopy.maxBloomFilterBytes;
      this.byteStreamSplitEnabled = ColumnProperty.builder(toCopy.byteStreamSplitEnabled);
      this.alp = ColumnProperty.builder(toCopy.alp);
      this.pforEnabled = ColumnProperty.builder(toCopy.pforEnabled);
      this.pforDeltaEnabled = ColumnProperty.builder(toCopy.pforDeltaEnabled);
      this.pforFastLanesDeltaEnabled = ColumnProperty.builder(toCopy.pforFastLanesDeltaEnabled);
      this.extraMetaData = toCopy.extraMetaData;
      this.statistics = ColumnProperty.builder(toCopy.statistics);
      this.statisticsEnabled = toCopy.statisticsEnabled;
      this.sizeStatistics = ColumnProperty.builder(toCopy.sizeStatistics);
      this.sizeStatisticsEnabled = toCopy.sizeStatisticsEnabled;
      this.columnCodecs = ColumnProperty.builder(toCopy.columnCodecs);
      this.columnCompressionLevels = ColumnProperty.builder(toCopy.columnCompressionLevels);
      this.contentDefinedChunking = toCopy.contentDefinedChunking;
    }

    /**
     * Set the Parquet format page size.
     *
     * @param pageSize an integer size in bytes
     * @return this builder for method chaining.
     */
    public Builder withPageSize(int pageSize) {
      Preconditions.checkArgument(pageSize > 0, "Invalid page size (negative): %s", pageSize);
      this.pageSize = pageSize;
      return this;
    }

    /**
     * Enable or disable dictionary encoding.
     *
     * @param enableDictionary whether dictionary encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withDictionaryEncoding(boolean enableDictionary) {
      this.enableDict.withDefaultValue(enableDictionary);
      return this;
    }

    /**
     * Enable or disable dictionary encoding for the specified column.
     *
     * @param columnPath       the path of the column (dot-string)
     * @param enableDictionary whether dictionary encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withDictionaryEncoding(String columnPath, boolean enableDictionary) {
      this.enableDict.withValue(columnPath, enableDictionary);
      return this;
    }

    /**
     * Enable or disable BYTE_STREAM_SPLIT encoding for FLOAT and DOUBLE columns.
     *
     * @param enable whether BYTE_STREAM_SPLIT encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withByteStreamSplitEncoding(boolean enable) {
      this.byteStreamSplitEnabled.withDefaultValue(
          enable ? ByteStreamSplitMode.FLOATING_POINT : ByteStreamSplitMode.NONE);
      return this;
    }

    /**
     * Enable or disable BYTE_STREAM_SPLIT encoding for specified columns.
     *
     * @param columnPath the path of the column (dot-string)
     * @param enable     whether BYTE_STREAM_SPLIT encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withByteStreamSplitEncoding(String columnPath, boolean enable) {
      this.byteStreamSplitEnabled.withValue(
          columnPath, enable ? ByteStreamSplitMode.EXTENDED : ByteStreamSplitMode.NONE);
      return this;
    }

    /**
     * Enable or disable BYTE_STREAM_SPLIT encoding for FLOAT, DOUBLE, INT32, INT64 and FIXED_LEN_BYTE_ARRAY columns.
     *
     * @param enable whether BYTE_STREAM_SPLIT encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withExtendedByteStreamSplitEncoding(boolean enable) {
      this.byteStreamSplitEnabled.withDefaultValue(
          enable ? ByteStreamSplitMode.EXTENDED : ByteStreamSplitMode.NONE);
      return this;
    }

    /**
     * Enable ALP encoding for FLOAT and DOUBLE columns, using the default configuration.
     *
     * @return this builder for method chaining.
     */
    public Builder withAlp() {
      return withAlp(AlpConfig.DEFAULT);
    }

    /**
     * Enable ALP encoding for FLOAT and DOUBLE columns with the given configuration.
     *
     * @param config the ALP configuration
     * @return this builder for method chaining.
     */
    public Builder withAlp(AlpConfig config) {
      this.alp.withDefaultValue(Objects.requireNonNull(config, "ALP config cannot be null"));
      return this;
    }

    /**
     * Enable ALP encoding for the specified column, using the default configuration.
     *
     * @param columnPath the path of the column (dot-string)
     * @return this builder for method chaining.
     */
    public Builder withAlp(String columnPath) {
      return withAlp(columnPath, AlpConfig.DEFAULT);
    }

    /**
     * Enable ALP encoding for the specified column with the given configuration.
     *
     * @param columnPath the path of the column (dot-string)
     * @param config     the ALP configuration
     * @return this builder for method chaining.
     */
    public Builder withAlp(String columnPath, AlpConfig config) {
      this.alp.withValue(columnPath, Objects.requireNonNull(config, "ALP config cannot be null"));
      return this;
    }

    /**
     * Disable ALP encoding for the specified column, overriding any default set by
     * {@link #withAlp()}.
     *
     * @param columnPath the path of the column (dot-string)
     * @return this builder for method chaining.
     */
    public Builder withoutAlp(String columnPath) {
      this.alp.withValue(columnPath, null);
      return this;
    }

    /**
     * Disable ALP encoding by default. Columns enabled individually by
     * {@link #withAlp(String)} keep it.
     *
     * @return this builder for method chaining.
     */
    public Builder withoutAlp() {
      this.alp.withDefaultValue(null);
      return this;
    }

    /**
     * Enable or disable PFOR encoding for INT32 and INT64 columns.
     *
     * @param enable whether PFOR encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withPforEncoding(boolean enable) {
      this.pforEnabled.withDefaultValue(enable);
      return this;
    }

    /**
     * Enable or disable PFOR encoding for the specified column.
     *
     * @param columnPath the path of the column (dot-string)
     * @param enable     whether PFOR encoding should be enabled
     * @return this builder for method chaining.
     */
    public Builder withPforEncoding(String columnPath, boolean enable) {
      this.pforEnabled.withValue(columnPath, enable);
      return this;
    }

    /**
     * Enable or disable the PFOR delta mode, in which a vector may be encoded as the
     * differences between its successive values rather than as the values. Enabled by
     * default: the writer costs both and keeps the cheaper, per vector, so leaving it on
     * cannot make a page larger than leaving it off, only slower to write.
     *
     * @param enable whether the PFOR delta mode should be enabled
     * @return this builder for method chaining.
     */
    public Builder withPforDeltaEncoding(boolean enable) {
      this.pforDeltaEnabled.withDefaultValue(enable);
      return this;
    }

    /**
     * Enable or disable the PFOR delta mode for the specified column.
     *
     * @param columnPath the path of the column (dot-string)
     * @param enable     whether the PFOR delta mode should be enabled
     * @return this builder for method chaining.
     */
    public Builder withPforDeltaEncoding(String columnPath, boolean enable) {
      this.pforDeltaEnabled.withValue(columnPath, enable);
      return this;
    }

    /**
     * Store PFOR's delta vectors in FastLanes' FL_ORDER, packing mode 1, which splits a vector's
     * running sum into 32 lane sums that a reader can compute independently. Only delta vectors of
     * a full block of 1024 INT32 values use FL_ORDER; all other vectors stay sequential. Each such
     * vector stores 31 32-bit lane bases (124 bytes) after its start value, and the writer counts
     * them in the delta mode's cost.
     *
     * <p>Disabled by default. A reader that predates packing mode 1 rejects the page rather than
     * misreading it.
     *
     * @param enable whether PFOR delta vectors should be stored in FL_ORDER
     * @return this builder for method chaining.
     */
    public Builder withPforFastLanesDeltaEncoding(boolean enable) {
      this.pforFastLanesDeltaEnabled.withDefaultValue(enable);
      return this;
    }

    /**
     * Enable or disable FastLanes' FL_ORDER for the PFOR delta vectors of the specified column.
     *
     * @param columnPath the path of the column (dot-string)
     * @param enable     whether PFOR delta vectors should be stored in FL_ORDER
     * @return this builder for method chaining.
     */
    public Builder withPforFastLanesDeltaEncoding(String columnPath, boolean enable) {
      this.pforFastLanesDeltaEnabled.withValue(columnPath, enable);
      return this;
    }

    /**
     * Set the Parquet format dictionary page size.
     *
     * @param dictionaryPageSize an integer size in bytes
     * @return this builder for method chaining.
     */
    public Builder withDictionaryPageSize(int dictionaryPageSize) {
      Preconditions.checkArgument(
          dictionaryPageSize > 0, "Invalid dictionary page size (negative): %s", dictionaryPageSize);
      this.dictPageSize = dictionaryPageSize;
      return this;
    }

    /**
     * Set the {@link WriterVersion format version}.
     *
     * @param version a {@code WriterVersion}
     * @return this builder for method chaining.
     */
    public Builder withWriterVersion(WriterVersion version) {
      this.writerVersion = version;
      return this;
    }

    public Builder withMinRowCountForPageSizeCheck(int min) {
      Preconditions.checkArgument(min > 0, "Invalid row count for page size check (negative): %s", min);
      this.minRowCountForPageSizeCheck = min;
      return this;
    }

    public Builder withMaxRowCountForPageSizeCheck(int max) {
      Preconditions.checkArgument(max > 0, "Invalid row count for page size check (negative): %s", max);
      this.maxRowCountForPageSizeCheck = max;
      return this;
    }

    public Builder withPageValueCountThreshold(int value) {
      Preconditions.checkArgument(value > 0, "Invalid page value count threshold (negative): %s", value);
      this.pageValueCountThreshold = value;
      return this;
    }

    // Do not attempt to predict next size check.  Prevents issues with rows that vary significantly in size.
    public Builder estimateRowCountForPageSizeCheck(boolean estimateNextSizeCheck) {
      this.estimateNextSizeCheck = estimateNextSizeCheck;
      return this;
    }

    public Builder withAllocator(ByteBufferAllocator allocator) {
      this.allocator = Objects.requireNonNull(allocator, "ByteBufferAllocator cannot be null");
      return this;
    }

    public Builder withValuesWriterFactory(ValuesWriterFactory factory) {
      this.valuesWriterFactory = Objects.requireNonNull(factory, "ValuesWriterFactory cannot be null");
      return this;
    }

    public Builder withColumnIndexTruncateLength(int length) {
      Preconditions.checkArgument(
          length > 0, "Invalid column index min/max truncate length (negative or zero) : %s", length);
      this.columnIndexTruncateLength = length;
      return this;
    }

    public Builder withStatisticsTruncateLength(int length) {
      Preconditions.checkArgument(
          length > 0, "Invalid statistics min/max truncate length (negative or zero) : %s", length);
      this.statisticsTruncateLength = length;
      return this;
    }

    /**
     * Set max Bloom filter bytes for related columns.
     *
     * @param maxBloomFilterBytes the max bytes of a Bloom filter bitset for a column.
     * @return this builder for method chaining
     */
    public Builder withMaxBloomFilterBytes(int maxBloomFilterBytes) {
      this.maxBloomFilterBytes = maxBloomFilterBytes;
      return this;
    }

    /**
     * Set Bloom filter NDV (number of distinct values) for the specified column.
     * If set for a column then the writing of the bloom filter for that column will be automatically enabled (see
     * {@link #withBloomFilterEnabled(String, boolean)}).
     *
     * @param columnPath the path of the column (dot-string)
     * @param ndv        the NDV of the column
     * @return this builder for method chaining
     */
    public Builder withBloomFilterNDV(String columnPath, long ndv) {
      Preconditions.checkArgument(ndv > 0, "Invalid NDV for column \"%s\": %s", columnPath, ndv);
      this.bloomFilterNDVs.withValue(columnPath, ndv);
      // Setting an NDV for a column implies writing a bloom filter
      this.bloomFilterEnabled.withValue(columnPath, true);
      return this;
    }

    public Builder withBloomFilterFPP(String columnPath, double fpp) {
      Preconditions.checkArgument(fpp > 0.0 && fpp < 1.0, "Invalid FPP for column \"%s\": %s", columnPath, fpp);
      this.bloomFilterFPPs.withValue(columnPath, fpp);
      return this;
    }

    /**
     * Enable or disable the bloom filter for the columns not specified by
     * {@link #withBloomFilterEnabled(String, boolean)}.
     *
     * @param enabled whether bloom filter shall be enabled for all columns
     * @return this builder for method chaining
     */
    public Builder withBloomFilterEnabled(boolean enabled) {
      this.bloomFilterEnabled.withDefaultValue(enabled);
      return this;
    }

    /**
     * Whether to use adaptive bloom filter to automatically adjust the bloom filter size according to
     * `parquet.bloom.filter.max.bytes`.
     * If NDV (number of distinct values) for a specified column is set, it will be ignored
     *
     * @param enabled whether to use adaptive bloom filter
     */
    public Builder withAdaptiveBloomFilterEnabled(boolean enabled) {
      this.adaptiveBloomFilterEnabled.withDefaultValue(enabled);
      return this;
    }

    /**
     * When `AdaptiveBloomFilter` is enabled, set how many bloom filter candidates to use.
     *
     * @param columnPath the path of the column (dot-string)
     * @param number     the number of candidates
     */
    public Builder withBloomFilterCandidatesNumber(String columnPath, int number) {
      Preconditions.checkArgument(
          number > 0, "Invalid candidates number for column \"%s\": %d", columnPath, number);
      this.numBloomFilterCandidates.withDefaultValue(number);
      return this;
    }

    /**
     * Enable or disable the bloom filter for the specified column.
     * One may either disable bloom filters for all columns by invoking {@link #withBloomFilterEnabled(boolean)} with a
     * {@code false} value and then enable the bloom filters for the required columns one-by-one by invoking this
     * method or vice versa.
     *
     * @param columnPath the path of the column (dot-string)
     * @param enabled    whether bloom filter shall be enabled
     * @return this builder for method chaining
     */
    public Builder withBloomFilterEnabled(String columnPath, boolean enabled) {
      this.bloomFilterEnabled.withValue(columnPath, enabled);
      return this;
    }

    public Builder withRowGroupRowCountLimit(int rowCount) {
      Preconditions.checkArgument(rowCount > 0, "Invalid row count limit for row groups: %s", rowCount);
      rowGroupRowCountLimit = rowCount;
      return this;
    }

    public Builder withPageRowCountLimit(int rowCount) {
      Preconditions.checkArgument(rowCount > 0, "Invalid row count limit for pages: %s", rowCount);
      pageRowCountLimit = rowCount;
      return this;
    }

    public Builder withContentDefinedChunking() {
      return withContentDefinedChunking(ContentDefinedChunkingOptions.DEFAULT);
    }

    /**
     * EXPERIMENTAL: Enable or disable content defined chunking, which also ends data pages at boundaries
     * derived from the values, so that files sharing a run of values share pages. Disabled by default.
     * The page size and row count limits still apply. Column write stores must then come from
     * {@link ParquetProperties#newColumnWriteStore(MessageType, PageWriteStore, BloomFilterWriteStore,
     * List)}.
     *
     * @param options the content defined chunking settings, or {@code null} to disable it
     * @return this builder for method chaining.
     */
    public Builder withContentDefinedChunking(ContentDefinedChunkingOptions options) {
      this.contentDefinedChunking = options;
      return this;
    }

    public Builder withPageWriteChecksumEnabled(boolean val) {
      this.pageWriteChecksumEnabled = val;
      return this;
    }

    public Builder withExtraMetaData(Map<String, String> extraMetaData) {
      this.extraMetaData = extraMetaData;
      return this;
    }

    /**
     * Enable or disable the statistics for given column. All column statistics are enabled by default.
     *
     * @param columnPath the given column
     * @param enabled enable or disable
     * @return this builder for method chaining
     */
    public Builder withStatisticsEnabled(String columnPath, boolean enabled) {
      this.statistics.withValue(columnPath, enabled);
      return this;
    }

    public Builder withStatisticsEnabled(boolean enabled) {
      this.statistics.withDefaultValue(enabled);
      this.statisticsEnabled = enabled;
      return this;
    }

    /**
     * Sets whether size statistics are enabled globally. When disabled, size statistics will not be collected
     * for any column unless explicitly enabled for specific columns.
     *
     * @param enabled whether to collect size statistics globally
     * @return this builder for method chaining
     */
    public Builder withSizeStatisticsEnabled(boolean enabled) {
      this.sizeStatistics.withDefaultValue(enabled);
      return this;
    }

    /**
     * Sets the size statistics enabled/disabled for the specified column. All column size statistics are enabled by default.
     *
     * @param columnPath the path of the column (dot-string)
     * @param enabled    whether to collect size statistics for the column
     * @return this builder for method chaining
     */
    public Builder withSizeStatisticsEnabled(String columnPath, boolean enabled) {
      this.sizeStatistics.withValue(columnPath, enabled);
      return this;
    }

    /**
     * Set the compression codec for the specified column.
     *
     * @param columnPath the path of the column (dot-string)
     * @param codec      the compression codec to use for this column
     * @return this builder for method chaining
     */
    public Builder withCompressionCodec(String columnPath, CompressionCodecName codec) {
      this.columnCodecs.withValue(columnPath, Objects.requireNonNull(codec, "codec cannot be null"));
      return this;
    }

    /**
     * Set the compression level for the specified column.
     * The valid range is codec-specific (e.g. ZSTD: negative levels trade ratio for speed, up to 22 for best compression (default 3), GZIP: 0–9 or -1 (default 6), BROTLI: 0–11 (default 1)).
     * Pass {@code null} to unset a previously configured level for that column.
     *
     * @param columnPath the path of the column (dot-string)
     * @param level      the compression level, or {@code null} to unset
     * @return this builder for method chaining
     */
    public Builder withCompressionLevel(String columnPath, Integer level) {
      this.columnCompressionLevels.withValue(columnPath, level);
      return this;
    }

    public ParquetProperties build() {
      ParquetProperties properties = new ParquetProperties(this);
      // we pass a constructed but uninitialized factory to ParquetProperties above as currently
      // creation of ValuesWriters is invoked from within ParquetProperties. In the future
      // we'd like to decouple that and won't need to pass an object to properties and then pass the
      // properties to the object.
      valuesWriterFactory.initialize(properties);

      return properties;
    }
  }
}
