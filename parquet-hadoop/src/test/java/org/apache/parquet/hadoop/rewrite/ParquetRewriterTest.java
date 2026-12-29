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
package org.apache.parquet.hadoop.rewrite;

import static java.util.Collections.emptyMap;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Offset.offset;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.Version;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.crypto.ParquetCryptoRuntimeException;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.IndexCache;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.CompressionConverter.TransParquetFileReader;
import org.apache.parquet.hadoop.util.EncDecProperties;
import org.apache.parquet.hadoop.util.EncryptionTestFile;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.hadoop.util.TestFileBuilder;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.InvalidRecordException;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.InvalidSchemaException;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "{0}")
@MethodSource("parameters")
public class ParquetRewriterTest {

  private static final class RewriterTestParams {
    private final ParquetProperties.WriterVersion writerVersion;
    private final String indexCacheStrategy;
    private final boolean usingHadoop;
    private final int numRecord;
    private final int rowsPerPage;

    private RewriterTestParams(
        ParquetProperties.WriterVersion writerVersion,
        String indexCacheStrategy,
        boolean usingHadoop,
        int numRecord,
        int rowsPerPage) {
      this.writerVersion = writerVersion;
      this.indexCacheStrategy = indexCacheStrategy;
      this.usingHadoop = usingHadoop;
      this.numRecord = numRecord;
      this.rowsPerPage = rowsPerPage;
    }

    ParquetProperties.WriterVersion writerVersion() {
      return writerVersion;
    }

    String indexCacheStrategy() {
      return indexCacheStrategy;
    }

    boolean usingHadoop() {
      return usingHadoop;
    }

    int numRecord() {
      return numRecord;
    }

    int rowsPerPage() {
      return rowsPerPage;
    }

    @Override
    public String toString() {
      return "WriterVersion = "
          + writerVersion
          + ", IndexCacheStrategy = "
          + indexCacheStrategy
          + ", UsingHadoop = "
          + usingHadoop
          + ", numRecord = "
          + numRecord
          + ", rowsPerPage = "
          + rowsPerPage;
    }
  }

  private int numRecord;
  private Configuration conf;
  private final ParquetConfiguration parquetConf = new PlainParquetConfiguration();
  private ParquetProperties.WriterVersion writerVersion;
  private IndexCache.CacheStrategy indexCacheStrategy;
  private boolean usingHadoop;

  private List<EncryptionTestFile> inputFiles = Lists.newArrayList();
  private List<EncryptionTestFile> inputFilesToJoin = Lists.newArrayList();
  private String outputFile = null;
  private ParquetRewriter rewriter = null;

  private EncryptionTestFile gzipEncryptionTestFileWithoutBloomFilterColumn;
  private EncryptionTestFile uncompressedEncryptionTestFileWithoutBloomFilterColumn;

  @Parameter
  private RewriterTestParams params;

  static Stream<Arguments> parameters() {
    final int defaultNumRecord = 10000;
    final int defaultRowsPerPage = defaultNumRecord / 5;
    return Stream.of(
        Arguments.of(new RewriterTestParams(PARQUET_1_0, "NONE", true, defaultNumRecord, defaultRowsPerPage)),
        Arguments.of(new RewriterTestParams(
            PARQUET_1_0, "PREFETCH_BLOCK", true, defaultNumRecord, defaultRowsPerPage)),
        Arguments.of(new RewriterTestParams(
            PARQUET_2_0, "PREFETCH_BLOCK", true, defaultNumRecord, defaultRowsPerPage)),
        Arguments.of(new RewriterTestParams(
            PARQUET_2_0, "PREFETCH_BLOCK", false, defaultNumRecord, defaultRowsPerPage)));
  }

  private void initTestState() throws IOException {
    this.writerVersion = params.writerVersion();
    this.indexCacheStrategy = IndexCache.CacheStrategy.valueOf(params.indexCacheStrategy());
    this.usingHadoop = params.usingHadoop();
    this.numRecord = params.numRecord();

    Configuration testConf = new Configuration();
    testConf.set("parquet.page.row.count.limit", Integer.toString(params.rowsPerPage()));
    this.conf = testConf;

    MessageType testSchema = createSchema();
    this.gzipEncryptionTestFileWithoutBloomFilterColumn = new TestFileBuilder(conf, testSchema)
        .withNumRecord(numRecord)
        .withCodec("GZIP")
        .withPageSize(1024)
        .withWriterVersion(this.writerVersion)
        .build();

    this.uncompressedEncryptionTestFileWithoutBloomFilterColumn = new TestFileBuilder(conf, testSchema)
        .withNumRecord(numRecord)
        .withCodec("UNCOMPRESSED")
        .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
        .withWriterVersion(this.writerVersion)
        .build();
  }

  private void testPruneSingleColumnTranslateCodec(List<Path> inputPaths) throws Exception {
    RewriteOptions.Builder builder = createBuilder(inputPaths);

    List<String> pruneColumns = Collections.singletonList("Gender");
    CompressionCodecName newCodec = CompressionCodecName.ZSTD;
    RewriteOptions options = builder.prune(pruneColumns)
        .transform(newCodec)
        .indexCacheStrategy(indexCacheStrategy)
        .build();

    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    // Verify the schema is not changed for the columns not pruned
    validateSchemaWithGenderColumnPruned(false);

    // Verify codec has been translated
    verifyCodec(
        outputFile,
        new HashSet<CompressionCodecName>() {
          {
            add(CompressionCodecName.ZSTD);
          }
        },
        null);

    // Verify the data are not changed for the columns not pruned
    validateColumnData(new HashSet<>(pruneColumns), Collections.emptySet(), null, false, emptyMap());

    // Verify the page index
    validatePageIndex(new HashSet<>(), false, emptyMap());

    // Verify original.created.by is preserved
    validateCreatedBy();
    validateRowGroupRowCount();
  }

  @BeforeEach
  public void setUp() throws IOException {
    outputFile = TestFileBuilder.createTempFile("test");
    inputFiles = Lists.newArrayList();
    inputFilesToJoin = new ArrayList<>();
    initTestState();
  }

  @Test
  public void testPruneSingleColumnTranslateCodecSingleFile() throws Exception {
    addGzipInputFile();
    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneSingleColumnTranslateCodec(inputPaths);
  }

  @Test
  public void testPruneSingleColumnTranslateCodecTwoFiles() throws Exception {
    addGzipInputFile();
    addUncompressedInputFile();
    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
        add(new Path(inputFiles.get(1).getFileName()));
      }
    };
    testPruneSingleColumnTranslateCodec(inputPaths);
  }

  private void testPruneNullifyTranslateCodec(List<Path> inputPaths) throws Exception {
    RewriteOptions.Builder builder = createBuilder(inputPaths);

    List<String> pruneColumns = Collections.singletonList("Gender");
    Map<String, MaskMode> maskColumns = new HashMap<>();
    maskColumns.put("Links.Forward", MaskMode.NULLIFY);
    CompressionCodecName newCodec = CompressionCodecName.ZSTD;
    RewriteOptions options = builder.prune(pruneColumns)
        .mask(maskColumns)
        .transform(newCodec)
        .indexCacheStrategy(indexCacheStrategy)
        .build();

    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    // Verify the schema are not changed for the columns not pruned
    validateSchemaWithGenderColumnPruned(false);

    // Verify codec has been translated
    verifyCodec(
        outputFile,
        new HashSet<CompressionCodecName>() {
          {
            add(newCodec);
          }
        },
        null);

    // Verify the data are not changed for the columns not pruned
    validateColumnData(new HashSet<>(pruneColumns), maskColumns.keySet(), null, false, emptyMap());

    // Verify the page index
    validatePageIndex(ImmutableSet.of("Links.Forward"), false, emptyMap());

    // Verify original.created.by is preserved
    validateCreatedBy();
    validateRowGroupRowCount();
  }

  @Test
  public void testPruneNullifyTranslateCodecSingleFile() throws Exception {
    addGzipInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneNullifyTranslateCodec(inputPaths);
  }

  @Test
  public void testPruneNullifyTranslateCodecTwoFiles() throws Exception {
    addGzipInputFile();
    addUncompressedInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
        add(new Path(inputFiles.get(1).getFileName()));
      }
    };
    testPruneNullifyTranslateCodec(inputPaths);
  }

  private void testPruneEncryptTranslateCodec(List<Path> inputPaths) throws Exception {
    RewriteOptions.Builder builder = createBuilder(inputPaths);

    // Prune
    List<String> pruneColumns = Collections.singletonList("Gender");
    builder.prune(pruneColumns);

    // Translate codec
    CompressionCodecName newCodec = CompressionCodecName.ZSTD;
    builder.transform(newCodec);

    // Encrypt
    String[] encryptColumns = {"DocId"};
    FileEncryptionProperties fileEncryptionProperties =
        EncDecProperties.getFileEncryptionProperties(encryptColumns, ParquetCipher.AES_GCM_CTR_V1, false);
    builder.encrypt(List.of(encryptColumns)).encryptionProperties(fileEncryptionProperties);

    builder.indexCacheStrategy(indexCacheStrategy);

    RewriteOptions options = builder.build();
    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    // Verify the schema is not changed for the columns not pruned
    validateSchemaWithGenderColumnPruned(false);

    // Verify codec has been translated
    FileDecryptionProperties fileDecryptionProperties = EncDecProperties.getFileDecryptionProperties();
    verifyCodec(
        outputFile,
        new HashSet<CompressionCodecName>() {
          {
            add(newCodec);
          }
        },
        fileDecryptionProperties);

    // Verify the data are not changed for the columns not pruned
    validateColumnData(
        new HashSet<>(pruneColumns), Collections.emptySet(), fileDecryptionProperties, false, emptyMap());

    // Verify column encryption
    ParquetMetadata metaData = getFileMetaData(outputFile, fileDecryptionProperties);
    assertThat(metaData.getBlocks()).isNotEmpty();
    List<ColumnChunkMetaData> columns = metaData.getBlocks().get(0).getColumns();
    Set<String> set = new HashSet<>(List.of(encryptColumns));
    for (ColumnChunkMetaData column : columns) {
      if (set.contains(column.getPath().toDotString())) {
        assertThat(column.isEncrypted()).isTrue();
      } else {
        assertThat(column.isEncrypted()).isFalse();
      }
    }

    // Verify original.created.by is preserved
    validateCreatedBy();
    validateRowGroupRowCount();
  }

  @Test
  public void testPruneEncryptTranslateCodecSingleFile() throws Exception {
    addGzipInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneEncryptTranslateCodec(inputPaths);
  }

  @Test
  public void testPruneEncryptTranslateCodecTwoFiles() throws Exception {
    addGzipInputFile();
    addUncompressedInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
        add(new Path(inputFiles.get(1).getFileName()));
      }
    };
    testPruneEncryptTranslateCodec(inputPaths);
  }

  @Test
  public void testRewriteWithoutColumnIndexes() throws Exception {
    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(ParquetRewriterTest.class
            .getResource("/test-file-with-no-column-indexes-1.parquet")
            .toURI()));
      }
    };

    inputFiles = inputPaths.stream()
        .map(p -> new EncryptionTestFile(p.toString(), null))
        .collect(Collectors.toList());

    RewriteOptions.Builder builder = createBuilder(inputPaths);

    Map<String, MaskMode> maskCols = Maps.newHashMap();
    maskCols.put("location.lat", MaskMode.NULLIFY);
    maskCols.put("location.lon", MaskMode.NULLIFY);
    maskCols.put("location", MaskMode.NULLIFY);

    List<String> pruneCols = Lists.newArrayList("phoneNumbers");

    RewriteOptions options = builder.mask(maskCols)
        .prune(pruneCols)
        .indexCacheStrategy(indexCacheStrategy)
        .build();
    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    // Verify the schema is not changed for the columns not pruned
    ParquetMetadata pmd =
        ParquetFileReader.readFooter(conf, new Path(outputFile), ParquetMetadataConverter.NO_FILTER);
    MessageType schema = pmd.getFileMetaData().getSchema();
    List<Type> fields = schema.getFields();
    assertThat(fields).hasSize(3);
    assertThat(fields.get(0).getName()).isEqualTo("id");
    assertThat(fields.get(1).getName()).isEqualTo("name");
    assertThat(fields.get(2).getName()).isEqualTo("location");
    List<Type> subFields = fields.get(2).asGroupType().getFields();
    assertThat(subFields).hasSize(2);
    assertThat(subFields.get(0).getName()).isEqualTo("lon");
    assertThat(subFields.get(1).getName()).isEqualTo("lat");

    try (ParquetReader<Group> outReader = ParquetReader.builder(new GroupReadSupport(), new Path(outputFile))
            .withConf(conf)
            .build();
        ParquetReader<Group> inReader = ParquetReader.builder(new GroupReadSupport(), inputPaths.get(0))
            .withConf(conf)
            .build(); ) {

      for (Group inRead = inReader.read(), outRead = outReader.read();
          inRead != null || outRead != null;
          inRead = inReader.read(), outRead = outReader.read()) {
        assertThat(inRead).isNotNull();
        assertThat(outRead).isNotNull();

        assertThat(outRead.getLong("id", 0)).isEqualTo(inRead.getLong("id", 0));
        assertThat(outRead.getString("name", 0)).isEqualTo(inRead.getString("name", 0));

        // location was null
        Group finalOutRead = outRead;
        assertThatThrownBy(() -> finalOutRead.getGroup("location", 0).getDouble("lat", 0))
            .isInstanceOf(RuntimeException.class)
            .hasMessageContaining("not found");
        assertThatThrownBy(() -> finalOutRead.getGroup("location", 0).getDouble("lon", 0))
            .isInstanceOf(RuntimeException.class)
            .hasMessageContaining("not found");

        // phone numbers was pruned
        assertThatThrownBy(() -> finalOutRead.getGroup("phoneNumbers", 0))
            .isInstanceOf(InvalidRecordException.class)
            .hasMessageContaining("phoneNumbers not found in");
      }
    }

    // Verify original.created.by is preserved
    validateCreatedBy();
    validateRowGroupRowCount();
  }

  @Test
  public void testNullifyNestedColumnsKeepsParentLevels() throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType("message m {"
        + " required int64 id;"
        + " optional group origin { optional double lat; }"
        + " optional group loc { optional double lat; optional double lon; }"
        + " optional group links { repeated binary fwd; } }");
    // The first row has null parents, so its levels differ from most other rows
    Path inputPath = new Path(TestFileBuilder.createTempFile("nullify-nested"));
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(inputPath)
        .withConf(conf)
        .withType(schema)
        .withWriterVersion(writerVersion)
        .build()) {
      for (int i = 0; i < numRecord; i++) {
        Group group = factory.newGroup().append("id", (long) i);
        if (i % 3 != 0) {
          group.addGroup("origin").append("lat", i + 0.5);
          group.addGroup("loc").append("lat", (double) i).append("lon", (double) -i);
        }
        if (i % 4 != 0) {
          Group links = group.addGroup("links");
          for (int j = 0; j < i % 4 - 1; j++) {
            links.append("fwd", "f" + i + "_" + j);
          }
        }
        writer.write(group);
      }
    }
    inputFiles = Lists.newArrayList(new EncryptionTestFile(inputPath.toString(), null));

    RewriteOptions options = createBuilder(ImmutableList.of(inputPath))
        .mask(ImmutableMap.of("loc.lat", MaskMode.NULLIFY, "links.fwd", MaskMode.NULLIFY))
        .indexCacheStrategy(indexCacheStrategy)
        .build();
    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    try (ParquetReader<Group> inReader = ParquetReader.builder(new GroupReadSupport(), inputPath)
            .withConf(conf)
            .build();
        ParquetReader<Group> outReader = ParquetReader.builder(new GroupReadSupport(), new Path(outputFile))
            .withConf(conf)
            .build()) {
      int rows = 0;
      for (Group in = inReader.read(), out = outReader.read();
          in != null || out != null;
          in = inReader.read(), out = outReader.read(), rows++) {
        assertThat(in).isNotNull();
        assertThat(out).isNotNull();
        assertThat(out.getLong("id", 0)).isEqualTo(in.getLong("id", 0));
        // The first lat has the same name and type as loc.lat, but only loc.lat is masked.
        assertThat(out.getFieldRepetitionCount("origin")).isEqualTo(in.getFieldRepetitionCount("origin"));
        if (in.getFieldRepetitionCount("origin") > 0) {
          assertThat(out.getGroup("origin", 0).getDouble("lat", 0))
              .isEqualTo(in.getGroup("origin", 0).getDouble("lat", 0));
        }
        assertThat(out.getFieldRepetitionCount("loc")).isEqualTo(in.getFieldRepetitionCount("loc"));
        if (in.getFieldRepetitionCount("loc") > 0) {
          Group outLoc = out.getGroup("loc", 0);
          assertThat(outLoc.getFieldRepetitionCount("lat")).isZero();
          assertThat(outLoc.getDouble("lon", 0))
              .isEqualTo(in.getGroup("loc", 0).getDouble("lon", 0));
        }
        assertThat(out.getFieldRepetitionCount("links")).isEqualTo(in.getFieldRepetitionCount("links"));
        if (in.getFieldRepetitionCount("links") > 0) {
          assertThat(out.getGroup("links", 0).getFieldRepetitionCount("fwd"))
              .isZero();
        }
      }
      assertThat(rows).isEqualTo(numRecord);
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(outputFile), conf))) {
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        for (ColumnChunkMetaData chunk : block.getColumns()) {
          // Every chunk holds one value per row, nullified ones included
          assertThat(chunk.getValueCount()).isEqualTo(block.getRowCount());
          OffsetIndex offsetIndex = reader.readOffsetIndex(chunk);
          assertThat(offsetIndex.getFirstRowIndex(offsetIndex.getPageCount() - 1))
              .isLessThan(block.getRowCount());
        }
      }
    }
    validateRowGroupRowCount();
  }

  @Test
  public void testNullifyMapValuesKeepsEntries() throws Exception {
    MessageType schema = MessageTypeParser.parseMessageType("message m {"
        + " required int64 id;"
        + " optional group m (MAP) { repeated group key_value {"
        + " required binary key (STRING); optional int32 value; } } }");
    // Row i has i % 4 entries, and every third value is already null
    Path inputPath = new Path(TestFileBuilder.createTempFile("nullify-map"));
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(inputPath)
        .withConf(conf)
        .withType(schema)
        .withWriterVersion(writerVersion)
        .build()) {
      for (int i = 0; i < numRecord; i++) {
        Group group = factory.newGroup().append("id", (long) i);
        Group map = group.addGroup("m");
        for (int j = 0; j < i % 4; j++) {
          Group entry = map.addGroup("key_value").append("key", "k" + j);
          if ((i + j) % 3 != 0) {
            entry.append("value", i * 10 + j);
          }
        }
        writer.write(group);
      }
    }
    inputFiles = Lists.newArrayList(new EncryptionTestFile(inputPath.toString(), null));

    RewriteOptions options = createBuilder(ImmutableList.of(inputPath))
        .mask(ImmutableMap.of("m.key_value.value", MaskMode.NULLIFY))
        .indexCacheStrategy(indexCacheStrategy)
        .build();
    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    try (ParquetReader<Group> inReader = ParquetReader.builder(new GroupReadSupport(), inputPath)
            .withConf(conf)
            .build();
        ParquetReader<Group> outReader = ParquetReader.builder(new GroupReadSupport(), new Path(outputFile))
            .withConf(conf)
            .build()) {
      int rows = 0;
      for (Group in = inReader.read(), out = outReader.read();
          in != null || out != null;
          in = inReader.read(), out = outReader.read(), rows++) {
        assertThat(in).isNotNull();
        assertThat(out).isNotNull();
        assertThat(out.getLong("id", 0)).isEqualTo(in.getLong("id", 0));
        Group inMap = in.getGroup("m", 0);
        Group outMap = out.getGroup("m", 0);
        int entries = inMap.getFieldRepetitionCount("key_value");
        assertThat(outMap.getFieldRepetitionCount("key_value")).isEqualTo(entries);
        for (int j = 0; j < entries; j++) {
          Group outEntry = outMap.getGroup("key_value", j);
          assertThat(outEntry.getString("key", 0))
              .isEqualTo(inMap.getGroup("key_value", j).getString("key", 0));
          assertThat(outEntry.getFieldRepetitionCount("value")).isZero();
        }
      }
      assertThat(rows).isEqualTo(numRecord);
    }
    validateRowGroupRowCount();
  }

  @Test
  void testNullifyOneOfTwoListsInTheSameGroup(@TempDir java.nio.file.Path tempDir) throws IOException {
    MessageType schema = MessageTypeParser.parseMessageType("message m { optional group event {"
        + " optional group scores (LIST) { repeated group list { optional int64 element; } }"
        + " optional group ids (LIST) { repeated group list { optional int64 element; } } } }");
    Path input = new Path(tempDir.resolve("lists.parquet").toUri());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(input)
        .withConf(conf)
        .withType(schema)
        .withWriterVersion(writerVersion)
        .build()) {
      Group row = new SimpleGroupFactory(schema).newGroup();
      Group event = row.addGroup("event");
      event.addGroup("scores").addGroup("list").append("element", 7L);
      Group ids = event.addGroup("ids");
      ids.addGroup("list").append("element", 8L);
      ids.addGroup("list").append("element", 9L);
      writer.write(row);
    }

    RewriteOptions options = createBuilder(ImmutableList.of(input))
        .mask(ImmutableMap.of("event.ids.list.element", MaskMode.NULLIFY))
        .indexCacheStrategy(indexCacheStrategy)
        .build();
    try (ParquetRewriter rewrite = new ParquetRewriter(options)) {
      rewrite.processBlocks();
    }

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(outputFile))
        .withConf(conf)
        .build()) {
      Group event = reader.read().getGroup("event", 0);
      Group scores = event.getGroup("scores", 0);
      assertThat(scores.getFieldRepetitionCount("list")).isOne();
      assertThat(scores.getGroup("list", 0).getLong("element", 0)).isEqualTo(7L);
      Group ids = event.getGroup("ids", 0);
      assertThat(ids.getFieldRepetitionCount("list")).isEqualTo(2);
      for (int i = 0; i < 2; i++) {
        assertThat(ids.getGroup("list", i).getFieldRepetitionCount("element"))
            .isZero();
      }
      assertThat(reader.read()).isNull();
    }
  }

  private void testNullifyAndEncryptColumn(List<Path> inputPaths) throws Exception {
    Map<String, MaskMode> maskColumns = new HashMap<>();
    maskColumns.put("Links.Forward", MaskMode.NULLIFY);

    String[] encryptColumns = {"DocId"};
    FileEncryptionProperties fileEncryptionProperties =
        EncDecProperties.getFileEncryptionProperties(encryptColumns, ParquetCipher.AES_GCM_CTR_V1, false);

    RewriteOptions.Builder builder = createBuilder(inputPaths);

    RewriteOptions options = builder.mask(maskColumns)
        .transform(CompressionCodecName.ZSTD)
        .encrypt(List.of(encryptColumns))
        .encryptionProperties(fileEncryptionProperties)
        .indexCacheStrategy(indexCacheStrategy)
        .build();

    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    FileDecryptionProperties fileDecryptionProperties = EncDecProperties.getFileDecryptionProperties();

    // Verify codec has not been changed
    verifyCodec(
        outputFile,
        new HashSet<CompressionCodecName>() {
          {
            add(CompressionCodecName.ZSTD);
          }
        },
        fileDecryptionProperties);

    // Verify the data are not changed for non-encrypted and non-masked columns.
    // Also make sure the masked column is nullified.
    validateColumnData(Collections.emptySet(), maskColumns.keySet(), fileDecryptionProperties, false, emptyMap());

    // Verify the page index
    validatePageIndex(ImmutableSet.of("DocId", "Links.Forward"), false, emptyMap());

    // Verify the column is encrypted
    ParquetMetadata metaData = getFileMetaData(outputFile, fileDecryptionProperties);
    assertThat(metaData.getBlocks()).isNotEmpty();
    Set<String> encryptedColumns = new HashSet<>(List.of(encryptColumns));
    for (BlockMetaData blockMetaData : metaData.getBlocks()) {
      List<ColumnChunkMetaData> columns = blockMetaData.getColumns();
      for (ColumnChunkMetaData column : columns) {
        if (encryptedColumns.contains(column.getPath().toDotString())) {
          assertThat(column.isEncrypted()).isTrue();
        } else {
          assertThat(column.isEncrypted()).isFalse();
        }
      }
    }
  }

  @Test
  public void testNullifyEncryptSingleFile() throws Exception {
    addGzipInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testNullifyAndEncryptColumn(inputPaths);
  }

  @Test
  public void testNullifyEncryptTwoFiles() throws Exception {
    addGzipInputFile();
    addUncompressedInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
        add(new Path(inputFiles.get(1).getFileName()));
      }
    };
    testNullifyAndEncryptColumn(inputPaths);
  }

  @Test
  public void testMergeTwoFilesOnly() throws Exception {
    addGzipInputFile();
    addUncompressedInputFile();

    // Only merge two files but do not change anything.
    List<Path> inputPaths = new ArrayList<>();
    for (EncryptionTestFile inputFile : inputFiles) {
      inputPaths.add(new Path(inputFile.getFileName()));
    }
    RewriteOptions.Builder builder = createBuilder(inputPaths);
    RewriteOptions options = builder.indexCacheStrategy(indexCacheStrategy).build();

    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    // Verify the schema is not changed
    ParquetMetadata pmd =
        ParquetFileReader.readFooter(conf, new Path(outputFile), ParquetMetadataConverter.NO_FILTER);
    MessageType schema = pmd.getFileMetaData().getSchema();
    MessageType expectSchema = createSchema();
    assertThat(schema).isEqualTo(expectSchema);

    // Verify codec has not been translated
    verifyCodec(
        outputFile,
        new HashSet<CompressionCodecName>() {
          {
            add(CompressionCodecName.GZIP);
            add(CompressionCodecName.UNCOMPRESSED);
          }
        },
        null);

    // Verify the merged data are not changed
    validateColumnData(Collections.emptySet(), Collections.emptySet(), null, false, emptyMap());

    // Verify the page index
    validatePageIndex(new HashSet<>(), false, emptyMap());

    // Verify original.created.by is preserved
    validateCreatedBy();
    validateRowGroupRowCount();
  }

  @Test
  public void testMergeTwoFilesOnlyRenameColumn() throws Exception {
    addGzipInputFile();
    addUncompressedInputFile();

    Map<String, String> renameColumns = ImmutableMap.of("Name", "NameRenamed");
    List<String> pruneColumns = ImmutableList.of("Gender");
    String[] encryptColumns = {"DocId"};
    FileEncryptionProperties fileEncryptionProperties =
        EncDecProperties.getFileEncryptionProperties(encryptColumns, ParquetCipher.AES_GCM_CTR_V1, false);
    List<Path> inputPaths =
        inputFiles.stream().map(x -> new Path(x.getFileName())).collect(Collectors.toList());
    RewriteOptions.Builder builder = createBuilder(inputPaths);
    RewriteOptions options = builder.indexCacheStrategy(indexCacheStrategy)
        .renameColumns(ImmutableMap.of("Name", "NameRenamed"))
        .prune(pruneColumns)
        .transform(CompressionCodecName.SNAPPY)
        .encrypt(List.of(encryptColumns))
        .encryptionProperties(fileEncryptionProperties)
        .build();

    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    FileDecryptionProperties fileDecryptionProperties = EncDecProperties.getFileDecryptionProperties();

    // Verify the schema is not changed
    ParquetMetadata pmd =
        ParquetFileReader.readFooter(conf, new Path(outputFile), ParquetMetadataConverter.NO_FILTER);
    MessageType schema = pmd.getFileMetaData().getSchema();
    MessageType expectSchema = createSchemaWithRenamed();
    assertThat(schema).isEqualTo(expectSchema);

    verifyCodec(outputFile, ImmutableSet.of(CompressionCodecName.SNAPPY), fileDecryptionProperties); // Verify codec
    // Verify the merged data are not changed
    validateColumnData(
        new HashSet<>(pruneColumns), Collections.emptySet(), fileDecryptionProperties, false, renameColumns);
    validatePageIndex(ImmutableSet.of("DocId"), false, renameColumns); // Verify the page index
    validateCreatedBy(); // Verify original.created.by is preserved
    validateRowGroupRowCount();

    ParquetMetadata metaData = getFileMetaData(outputFile, fileDecryptionProperties);
    assertThat(metaData.getBlocks()).isNotEmpty();
    Set<String> encryptedColumns = new HashSet<>(List.of(encryptColumns));
    for (BlockMetaData blockMetaData : metaData.getBlocks()) {
      List<ColumnChunkMetaData> columns = blockMetaData.getColumns();
      for (ColumnChunkMetaData column : columns) {
        if (encryptedColumns.contains(column.getPath().toDotString())) {
          assertThat(column.isEncrypted()).isTrue();
        } else {
          assertThat(column.isEncrypted()).isFalse();
        }
      }
    }
  }

  @Test
  public void testMergeTwoFilesWithDifferentSchema() throws Exception {
    assertThatThrownBy(() -> testMergeTwoFilesWithDifferentSchemaSetup(true, null, null))
        .isInstanceOf(InvalidSchemaException.class)
        .hasMessageContaining("Input files have different schemas, current file:");
  }

  @Test
  public void testMergeTwoFilesToJoinWithDifferentSchema() throws Exception {
    assertThatThrownBy(() -> testMergeTwoFilesWithDifferentSchemaSetup(false, null, null))
        .isInstanceOf(InvalidSchemaException.class)
        .hasMessageContaining("Input files have different schemas, current file:");
  }

  @Test
  public void testMergeTwoFilesWithWrongDestinationRenamedColumn() throws Exception {
    assertThatThrownBy(() -> testMergeTwoFilesWithDifferentSchemaSetup(
            null, ImmutableMap.of("WrongColumnName", "WrongColumnNameRenamed"), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Column to rename 'WrongColumnName' is not found in input files schema");
  }

  @Test
  public void testMergeTwoFilesWithWrongSourceRenamedColumn() throws Exception {
    assertThatThrownBy(
            () -> testMergeTwoFilesWithDifferentSchemaSetup(null, ImmutableMap.of("Name", "DocId"), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Renamed column target name 'DocId' is already present in a schema");
  }

  @Test
  public void testMergeTwoFilesNullifyAndRenamedSameColumn() throws Exception {
    assertThatThrownBy(() -> testMergeTwoFilesWithDifferentSchemaSetup(
            null, ImmutableMap.of("Name", "NameRenamed"), ImmutableMap.of("Name", MaskMode.NULLIFY)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot nullify and rename the same column");
  }

  @Test
  public void testInputFileReadersClosedWhenLaterInputFileFailsToOpen() throws Exception {
    MessageType schema = new MessageType("schema", new PrimitiveType(OPTIONAL, INT64, "DocId"));
    EncryptionTestFile file = new TestFileBuilder(conf, schema)
        .withNumRecord(numRecord)
        .withCodec("UNCOMPRESSED")
        .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
        .withWriterVersion(writerVersion)
        .build();

    CloseRecordingInputFile openable =
        new CloseRecordingInputFile(HadoopInputFile.fromPath(new Path(file.getFileName()), conf));
    InputFile failing = new InputFile() {
      @Override
      public long getLength() {
        return 0;
      }

      @Override
      public SeekableInputStream newStream() throws IOException {
        throw new IOException("simulated open failure");
      }
    };

    OutputFile output = HadoopOutputFile.fromPath(new Path(outputFile), conf);
    RewriteOptions options =
        new RewriteOptions.Builder(parquetConf, Arrays.asList(openable, failing), output).build();

    assertThatThrownBy(() -> new ParquetRewriter(options))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Failed to open input file: " + failing);
    assertThat(openable.isStreamClosed()).isTrue();
  }

  /**
   * An {@link InputFile} that delegates to another one but records whether the {@link SeekableInputStream} it handed
   * out was closed, so a test can assert that already-opened readers are released on a later failure.
   */
  private static class CloseRecordingInputFile implements InputFile {
    private final InputFile delegate;
    private final AtomicBoolean streamClosed = new AtomicBoolean(false);

    CloseRecordingInputFile(InputFile delegate) {
      this.delegate = delegate;
    }

    boolean isStreamClosed() {
      return streamClosed.get();
    }

    @Override
    public long getLength() throws IOException {
      return delegate.getLength();
    }

    @Override
    public SeekableInputStream newStream() throws IOException {
      SeekableInputStream stream = delegate.newStream();
      return new DelegatingSeekableInputStream(stream) {
        @Override
        public long getPos() throws IOException {
          return stream.getPos();
        }

        @Override
        public void seek(long newPos) throws IOException {
          stream.seek(newPos);
        }

        @Override
        public void close() throws IOException {
          streamClosed.set(true);
          super.close();
        }
      };
    }
  }

  public void testMergeTwoFilesWithDifferentSchemaSetup(
      Boolean wrongSchemaInInputFile, Map<String, String> renameColumns, Map<String, MaskMode> maskColumns)
      throws Exception {
    MessageType schema1 = new MessageType(
        "schema",
        new PrimitiveType(OPTIONAL, INT64, "DocId"),
        new PrimitiveType(REQUIRED, BINARY, "Name"),
        new PrimitiveType(OPTIONAL, BINARY, "Gender"),
        new GroupType(
            OPTIONAL,
            "Links",
            new PrimitiveType(REPEATED, BINARY, "Backward"),
            new PrimitiveType(REPEATED, BINARY, "Forward")));
    MessageType schema2 = new MessageType(
        "schema",
        new PrimitiveType(OPTIONAL, INT64, "DocId"),
        new PrimitiveType(REQUIRED, BINARY, "Name"),
        new PrimitiveType(OPTIONAL, BINARY, "Gender"));
    inputFiles = Lists.newArrayList();
    inputFiles.add(new TestFileBuilder(conf, schema1)
        .withNumRecord(numRecord)
        .withCodec("UNCOMPRESSED")
        .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
        .withWriterVersion(writerVersion)
        .build());
    inputFilesToJoin.add(new TestFileBuilder(conf, schema1)
        .withNumRecord(numRecord)
        .withCodec("UNCOMPRESSED")
        .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
        .withWriterVersion(writerVersion)
        .build());
    if (wrongSchemaInInputFile != null) {
      if (wrongSchemaInInputFile) {
        inputFiles.add(new TestFileBuilder(conf, schema2)
            .withNumRecord(numRecord)
            .withCodec("UNCOMPRESSED")
            .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
            .withWriterVersion(writerVersion)
            .build());
      } else {
        inputFilesToJoin.add(new TestFileBuilder(conf, schema2)
            .withNumRecord(numRecord)
            .withCodec("UNCOMPRESSED")
            .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
            .withWriterVersion(writerVersion)
            .build());
      }
    }

    RewriteOptions.Builder builder = createBuilder(
        inputFiles.stream().map(x -> new Path(x.getFileName())).collect(Collectors.toList()),
        inputFilesToJoin.stream().map(x -> new Path(x.getFileName())).collect(Collectors.toList()),
        false);
    RewriteOptions options = builder.indexCacheStrategy(indexCacheStrategy)
        .renameColumns(renameColumns)
        .mask(maskColumns)
        .build();

    // This should throw an exception because the schemas are different
    rewriter = new ParquetRewriter(options);
  }

  @Test
  public void testRewriteFileWithMultipleBlocks() throws Exception {
    addGzipInputFile();

    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneSingleColumnTranslateCodec(inputPaths);
  }

  @Test
  public void testPruneSingleColumnTranslateCodecAndEnableBloomFilter() throws Exception {
    testSingleInputFileSetupWithBloomFilter("DocId");
    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneSingleColumnTranslateCodec(inputPaths);

    // Verify bloom filters
    Map<ColumnPath, List<BloomFilter>> inputBloomFilters = allInputBloomFilters();
    Map<ColumnPath, List<BloomFilter>> outputBloomFilters = allOutputBloomFilters(null);
    assertThat(outputBloomFilters).isEqualTo(inputBloomFilters);
  }

  @Test
  public void testPruneNullifyTranslateCodecAndEnableBloomFilter() throws Exception {
    testSingleInputFileSetupWithBloomFilter("DocId", "Links.Forward");
    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneNullifyTranslateCodec(inputPaths);

    // Verify bloom filters
    Map<ColumnPath, List<BloomFilter>> inputBloomFilters = allInputBloomFilters();
    assertThat(inputBloomFilters)
        .containsOnlyKeys(ColumnPath.fromDotString("Links.Forward"), ColumnPath.fromDotString("DocId"));

    Map<ColumnPath, List<BloomFilter>> outputBloomFilters = allOutputBloomFilters(null);
    assertThat(outputBloomFilters).hasSize(1);
    assertThat(outputBloomFilters).containsKey(ColumnPath.fromDotString("DocId"));

    inputBloomFilters.remove(ColumnPath.fromDotString("Links.Forward"));
    assertThat(outputBloomFilters).isEqualTo(inputBloomFilters);
  }

  @Test
  public void testPruneEncryptTranslateCodecAndEnableBloomFilter() throws Exception {
    testSingleInputFileSetupWithBloomFilter("DocId", "Links.Forward");
    List<Path> inputPaths = new ArrayList<Path>() {
      {
        add(new Path(inputFiles.get(0).getFileName()));
      }
    };
    testPruneEncryptTranslateCodec(inputPaths);

    // Verify bloom filters
    Map<ColumnPath, List<BloomFilter>> inputBloomFilters = allInputBloomFilters();

    // Cannot read without FileDecryptionProperties
    assertThatThrownBy(() -> allOutputBloomFilters(null))
        .isInstanceOf(ParquetCryptoRuntimeException.class)
        .hasMessageContaining("Null File Decryptor");

    FileDecryptionProperties fileDecryptionProperties = EncDecProperties.getFileDecryptionProperties();
    Map<ColumnPath, List<BloomFilter>> outputBloomFilters = allOutputBloomFilters(fileDecryptionProperties);
    assertThat(outputBloomFilters).isEqualTo(inputBloomFilters);
  }

  private void testSingleInputFileSetupWithBloomFilter(String... bloomFilterEnabledColumns) throws IOException {
    testSingleInputFileSetup(bloomFilterEnabledColumns);
  }

  private void testSingleInputFileSetup(String... bloomFilterEnabledColumns) throws IOException {
    MessageType schema = createSchema();
    inputFiles = Lists.newArrayList();
    inputFiles.add(new TestFileBuilder(conf, schema)
        .withNumRecord(numRecord)
        .withCodec("GZIP")
        .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
        .withRowGroupSize(ParquetWriter.DEFAULT_BLOCK_SIZE)
        .withBloomFilterEnabled(bloomFilterEnabledColumns)
        .withWriterVersion(writerVersion)
        .build());
  }

  @Test
  public void testFilesToJoinHaveDifferentRowCount() throws Exception {
    MessageType schema1 = new MessageType("schema", new PrimitiveType(OPTIONAL, INT64, "DocId"));
    MessageType schema2 = new MessageType("schema", new PrimitiveType(REQUIRED, BINARY, "Name"));
    inputFiles = ImmutableList.of(
        new TestFileBuilder(conf, schema1).withNumRecord(numRecord).build());
    inputFilesToJoin = ImmutableList.of(
        new TestFileBuilder(conf, schema2).withNumRecord(numRecord / 2).build());
    RewriteOptions.Builder builder = createBuilder(
        inputFiles.stream().map(x -> new Path(x.getFileName())).collect(Collectors.toList()),
        inputFilesToJoin.stream().map(x -> new Path(x.getFileName())).collect(Collectors.toList()),
        true);
    RewriteOptions options = builder.build();
    // This should throw an exception because the row count is different
    assertThatThrownBy(() -> new ParquetRewriter(options))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("The number of rows in each block must match");
  }

  @Test
  public void testOneInputFileManyInputFilesToJoinWithJoinColumnsOverwrite() throws Exception {
    testOneInputFileManyInputFilesToJoinSetup(true);
  }

  @Test
  public void testOneInputFileManyInputFilesToJoinWithoutJoinColumnsOverwrite() throws Exception {
    testOneInputFileManyInputFilesToJoinSetup(false);
  }

  public void testOneInputFileManyInputFilesToJoinSetup(boolean joinColumnsOverwrite) throws Exception {
    testOneInputFileManyInputFilesToJoinSetup();

    String encryptColumn = "DocId";
    String pruneColumn = "Gender";

    FileEncryptionProperties fileEncryptionProperties = EncDecProperties.getFileEncryptionProperties(
        new String[] {encryptColumn}, ParquetCipher.AES_GCM_CTR_V1, false);
    FileDecryptionProperties fileDecryptionProperties = EncDecProperties.getFileDecryptionProperties();

    List<Path> inputPathsL =
        inputFiles.stream().map(x -> new Path(x.getFileName())).collect(Collectors.toList());
    List<Path> inputPathsR =
        inputFilesToJoin.stream().map(y -> new Path(y.getFileName())).collect(Collectors.toList());
    List<String> pruneColumns = ImmutableList.of(pruneColumn);
    Map<String, MaskMode> maskColumns = ImmutableMap.of(encryptColumn, MaskMode.NULLIFY);
    RewriteOptions options = createBuilder(inputPathsL, inputPathsR, true)
        .prune(pruneColumns)
        .mask(maskColumns)
        .transform(CompressionCodecName.ZSTD)
        .indexCacheStrategy(indexCacheStrategy)
        .overwriteInputWithJoinColumns(joinColumnsOverwrite)
        .encrypt(ImmutableList.of(encryptColumn))
        .encryptionProperties(fileEncryptionProperties)
        .build();

    rewriter = new ParquetRewriter(options);
    rewriter.processBlocks();
    rewriter.close();

    Map<ColumnPath, List<BloomFilter>> inputBloomFilters = allInputBloomFilters();
    Map<ColumnPath, List<BloomFilter>> outputBloomFilters = allOutputBloomFilters(fileDecryptionProperties);
    Set<ColumnPath> schemaRColumns = createSchemaToJoin().getColumns().stream()
        .map(x -> ColumnPath.get(x.getPath()))
        .collect(Collectors.toSet());
    Set<ColumnPath> rBloomFilters = outputBloomFilters.keySet().stream()
        .filter(schemaRColumns::contains)
        .collect(Collectors.toSet());

    // Verify column encryption
    ParquetMetadata metaData = getFileMetaData(outputFile, fileDecryptionProperties);
    assertThat(metaData.getBlocks()).isNotEmpty();
    List<ColumnChunkMetaData> columns = metaData.getBlocks().get(0).getColumns();
    Set<String> set = ImmutableSet.of(encryptColumn);
    for (ColumnChunkMetaData column : columns) {
      if (set.contains(column.getPath().toDotString())) {
        assertThat(column.isEncrypted()).isTrue();
      } else {
        assertThat(column.isEncrypted()).isFalse();
      }
    }

    validateColumnData(
        new HashSet<>(pruneColumns),
        maskColumns.keySet(),
        fileDecryptionProperties,
        joinColumnsOverwrite,
        emptyMap()); // Verify data
    validateSchemaWithGenderColumnPruned(true); // Verify schema
    validateCreatedBy(); // Verify original.created.by
    assertThat(rBloomFilters).isEqualTo(inputBloomFilters.keySet()); // Verify bloom filters
    verifyCodec(outputFile, ImmutableSet.of(CompressionCodecName.ZSTD), fileDecryptionProperties); // Verify codec
    validatePageIndex(ImmutableSet.of(encryptColumn), joinColumnsOverwrite, emptyMap());
  }

  private void testOneInputFileManyInputFilesToJoinSetup() throws IOException {
    inputFiles = Lists.newArrayList(new TestFileBuilder(conf, createSchema())
        .withNumRecord(numRecord)
        .withRowGroupSize(1 * 1024 * 1024)
        .withCodec("GZIP")
        .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
        .withWriterVersion(writerVersion)
        .build());

    List<Long> rowGroupRowCounts = ParquetFileReader.readFooter(
            conf, new Path(inputFiles.get(0).getFileName()), ParquetMetadataConverter.NO_FILTER)
        .getBlocks()
        .stream()
        .map(BlockMetaData::getRowCount)
        .collect(Collectors.toList());

    for (long count : rowGroupRowCounts) {
      inputFilesToJoin.add(new TestFileBuilder(conf, createSchemaToJoin())
          .withNumRecord((int) count)
          .withCodec("UNCOMPRESSED")
          .withPageSize(ParquetProperties.DEFAULT_PAGE_SIZE)
          .withWriterVersion(writerVersion)
          .build());
    }
  }

  private MessageType createSchema() {
    return new MessageType(
        "schema",
        new PrimitiveType(OPTIONAL, INT64, "DocId"),
        new PrimitiveType(REQUIRED, BINARY, "Name"),
        new PrimitiveType(OPTIONAL, BINARY, "Gender"),
        new PrimitiveType(REPEATED, FLOAT, "FloatFraction"),
        new PrimitiveType(OPTIONAL, DOUBLE, "DoubleFraction"),
        new GroupType(
            OPTIONAL,
            "Links",
            new PrimitiveType(REPEATED, BINARY, "Backward"),
            new PrimitiveType(REPEATED, BINARY, "Forward")));
  }

  private MessageType createSchemaToJoin() {
    return new MessageType(
        "schema",
        new PrimitiveType(REPEATED, FLOAT, "FloatFraction"),
        new PrimitiveType(OPTIONAL, INT64, "Age"),
        new GroupType(
            OPTIONAL,
            "Links",
            new PrimitiveType(REPEATED, BINARY, "Backward"),
            new PrimitiveType(REPEATED, BINARY, "Forward")));
  }

  private MessageType createSchemaWithRenamed() {
    return new MessageType(
        "schema",
        new PrimitiveType(OPTIONAL, INT64, "DocId"),
        new PrimitiveType(REQUIRED, BINARY, "NameRenamed"),
        new PrimitiveType(REPEATED, FLOAT, "FloatFraction"),
        new PrimitiveType(OPTIONAL, DOUBLE, "DoubleFraction"),
        new GroupType(
            OPTIONAL,
            "Links",
            new PrimitiveType(REPEATED, BINARY, "Backward"),
            new PrimitiveType(REPEATED, BINARY, "Forward")));
  }

  private void validateColumnData(
      Set<String> prunePaths,
      Set<String> nullifiedPaths,
      FileDecryptionProperties fileDecryptionProperties,
      Boolean joinColumnsOverwrite,
      Map<String, String> renameColumns)
      throws IOException {
    ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(outputFile))
        .withConf(conf)
        .withDecryption(fileDecryptionProperties)
        .build();

    List<SimpleGroup> filesMain = inputFiles.stream()
        .flatMap(x -> Arrays.stream(x.getFileContent()))
        .collect(Collectors.toList());
    List<SimpleGroup> filesJoined = inputFilesToJoin.stream()
        .flatMap(x -> Arrays.stream(x.getFileContent()))
        .collect(Collectors.toList());
    BiFunction<String, Integer, Group> groupsExpected = (name, rowIdx) -> {
      if (!filesMain.get(0).getType().containsField(name)
          || joinColumnsOverwrite
              && !filesJoined.isEmpty()
              && filesJoined.get(0).getType().containsField(name)) {
        return filesJoined.get(rowIdx);
      } else {
        return filesMain.get(rowIdx);
      }
    };

    int totalRows =
        inputFiles.stream().mapToInt(x -> x.getFileContent().length).sum();
    for (int i = 0; i < totalRows; i++) {
      Group groupActual = reader.read();
      assertThat(groupActual).isNotNull();

      if (!prunePaths.contains("DocId")) {
        if (nullifiedPaths.contains("DocId")) {
          assertThatThrownBy(() -> groupActual.getLong("DocId", 0))
              .isInstanceOf(RuntimeException.class)
              .hasMessageContaining("not found");
        } else {
          assertThat(groupActual.getLong("DocId", 0))
              .isEqualTo(groupsExpected.apply("DocId", i).getLong("DocId", 0));
        }
      }

      if (!prunePaths.contains("Name") && !nullifiedPaths.contains("Name")) {
        String colName = renameColumns.getOrDefault("Name", "Name");
        assertThat(groupActual.getBinary(colName, 0).getBytes())
            .isEqualTo(groupsExpected
                .apply("Name", i)
                .getBinary("Name", 0)
                .getBytes());
      }

      if (!prunePaths.contains("Gender") && !nullifiedPaths.contains("Gender")) {
        assertThat(groupActual.getBinary("Gender", 0).getBytes())
            .isEqualTo(groupsExpected
                .apply("Gender", i)
                .getBinary("Gender", 0)
                .getBytes());
      }

      if (!prunePaths.contains("FloatFraction") && !nullifiedPaths.contains("FloatFraction")) {
        assertThat(groupActual.getFloat("FloatFraction", 0))
            .isCloseTo(groupsExpected.apply("FloatFraction", i).getFloat("FloatFraction", 0), offset(0f));
      }

      if (!prunePaths.contains("DoubleFraction") && !nullifiedPaths.contains("DoubleFraction")) {
        assertThat(groupActual.getDouble("DoubleFraction", 0))
            .isCloseTo(
                groupsExpected.apply("DoubleFraction", i).getDouble("DoubleFraction", 0), offset(0.0));
      }

      Group subGroup = groupActual.getGroup("Links", 0);

      if (!prunePaths.contains("Links.Backward") && !nullifiedPaths.contains("Links.Backward")) {
        assertThat(subGroup.getBinary("Backward", 0).getBytes())
            .isEqualTo(groupsExpected
                .apply("Links", i)
                .getGroup("Links", 0)
                .getBinary("Backward", 0)
                .getBytes());
      }

      if (!prunePaths.contains("Links.Forward")) {
        if (nullifiedPaths.contains("Links.Forward")) {
          assertThatThrownBy(() -> subGroup.getBinary("Forward", 0))
              .isInstanceOf(RuntimeException.class)
              .hasMessageContaining("not found");
        } else {
          assertThat(subGroup.getBinary("Forward", 0).getBytes())
              .isEqualTo(groupsExpected
                  .apply("Links", i)
                  .getGroup("Links", 0)
                  .getBinary("Forward", 0)
                  .getBytes());
        }
      }
    }

    reader.close();
  }

  private ParquetMetadata getFileMetaData(String file, FileDecryptionProperties fileDecryptionProperties)
      throws IOException {
    ParquetReadOptions readOptions = ParquetReadOptions.builder()
        .withDecryption(fileDecryptionProperties)
        .build();
    ParquetMetadata pmd;
    InputFile inputFile = HadoopInputFile.fromPath(new Path(file), conf);
    try (SeekableInputStream in = inputFile.newStream()) {
      pmd = ParquetFileReader.readFooter(inputFile, readOptions, in);
    }
    return pmd;
  }

  private void verifyCodec(
      String file, Set<CompressionCodecName> expectedCodecs, FileDecryptionProperties fileDecryptionProperties)
      throws IOException {
    Set<CompressionCodecName> codecs = new HashSet<>();
    ParquetMetadata pmd = getFileMetaData(file, fileDecryptionProperties);
    for (int i = 0; i < pmd.getBlocks().size(); i++) {
      BlockMetaData block = pmd.getBlocks().get(i);
      for (int j = 0; j < block.getColumns().size(); ++j) {
        ColumnChunkMetaData columnChunkMetaData = block.getColumns().get(j);
        codecs.add(columnChunkMetaData.getCodec());
      }
    }
    assertThat(codecs).isEqualTo(expectedCodecs);
  }

  @FunctionalInterface
  interface CheckedFunction<T, R> {
    R apply(T t) throws IOException;
  }

  private ColumnPath normalizeFieldsInPath(ColumnPath path, Map<String, String> renameColumns) {
    String[] pathArray = path.toArray();
    if (renameColumns != null) {
      pathArray[0] = renameColumns.getOrDefault(pathArray[0], pathArray[0]);
    }
    return ColumnPath.get(pathArray);
  }

  /**
   * Verify the page index is correct.
   *
   * @param exclude the columns to exclude from comparison, for example because they were nullified.
   * @param joinColumnsOverwrite whether a join columns overwrote existing overlapping columns.
   */
  private void validatePageIndex(Set<String> exclude, boolean joinColumnsOverwrite, Map<String, String> renameColumns)
      throws Exception {
    class BlockMeta {
      final TransParquetFileReader reader;
      final BlockMetaData blockMeta;
      final Map<ColumnPath, ColumnChunkMetaData> colPathToMeta;

      BlockMeta(
          TransParquetFileReader reader,
          BlockMetaData blockMeta,
          Map<ColumnPath, ColumnChunkMetaData> colPathToMeta) {
        this.reader = reader;
        this.blockMeta = blockMeta;
        this.colPathToMeta = colPathToMeta;
      }
    }
    CheckedFunction<List<String>, List<BlockMeta>> blockMetaExtractor = files -> {
      List<BlockMeta> result = new ArrayList<>();
      for (String inputFile : files) {
        TransParquetFileReader reader = new TransParquetFileReader(
            HadoopInputFile.fromPath(new Path(inputFile), conf),
            HadoopReadOptions.builder(conf).build());
        reader.getFooter()
            .getBlocks()
            .forEach(blockMetaData -> result.add(new BlockMeta(
                reader,
                blockMetaData,
                blockMetaData.getColumns().stream()
                    .collect(
                        Collectors.toMap(ColumnChunkMetaData::getPath, Function.identity())))));
      }
      return result;
    };

    List<BlockMeta> inBlocksMain = blockMetaExtractor.apply(
        inputFiles.stream().map(EncryptionTestFile::getFileName).collect(Collectors.toList()));
    List<BlockMeta> inBlocksJoined = blockMetaExtractor.apply(
        inputFilesToJoin.stream().map(EncryptionTestFile::getFileName).collect(Collectors.toList()));
    List<BlockMeta> outBlocks = blockMetaExtractor.apply(ImmutableList.of(outputFile));
    Map<String, String> renameColumnsInverted =
        renameColumns.entrySet().stream().collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));
    for (int blockIdx = 0; blockIdx < outBlocks.size(); blockIdx++) {
      BlockMetaData outBlockMeta = outBlocks.get(blockIdx).blockMeta;
      TransParquetFileReader outReader = outBlocks.get(blockIdx).reader;
      for (ColumnChunkMetaData outChunk : outBlockMeta.getColumns()) {
        if (exclude.contains(outChunk.getPath().toDotString())) continue;
        TransParquetFileReader inReader;
        BlockMetaData inBlockMeta;
        ColumnChunkMetaData inChunk;
        ColumnPath colPath = normalizeFieldsInPath(outChunk.getPath(), renameColumnsInverted);
        if (!inBlocksMain.get(blockIdx).colPathToMeta.containsKey(colPath)
            || joinColumnsOverwrite
                && !inBlocksJoined.isEmpty()
                && inBlocksJoined.get(blockIdx).colPathToMeta.containsKey(colPath)) {
          inReader = inBlocksJoined.get(blockIdx).reader;
          inBlockMeta = inBlocksJoined.get(blockIdx).blockMeta;
          inChunk = inBlocksJoined.get(blockIdx).colPathToMeta.get(colPath);
        } else {
          inReader = inBlocksMain.get(blockIdx).reader;
          inBlockMeta = inBlocksMain.get(blockIdx).blockMeta;
          inChunk = inBlocksMain.get(blockIdx).colPathToMeta.get(colPath);
        }

        ColumnIndex inColumnIndex = inReader.readColumnIndex(inChunk);
        OffsetIndex inOffsetIndex = inReader.readOffsetIndex(inChunk);
        ColumnIndex outColumnIndex = outReader.readColumnIndex(outChunk);
        OffsetIndex outOffsetIndex = outReader.readOffsetIndex(outChunk);
        if (inColumnIndex != null) {
          assertThat(outColumnIndex.getBoundaryOrder()).isEqualTo(inColumnIndex.getBoundaryOrder());
          assertThat(outColumnIndex.getMaxValues()).containsExactlyElementsOf(inColumnIndex.getMaxValues());
          assertThat(outColumnIndex.getMinValues()).containsExactlyElementsOf(inColumnIndex.getMinValues());
          assertThat(outColumnIndex.getNullCounts()).containsExactlyElementsOf(inColumnIndex.getNullCounts());
        }
        if (inOffsetIndex != null) {
          List<Long> inOffsets = getOffsets(inReader, inChunk);
          List<Long> outOffsets = getOffsets(outReader, outChunk);
          assertThat(outOffsets).hasSameSizeAs(inOffsets);
          assertThat(inOffsetIndex.getPageCount()).isEqualTo(inOffsets.size());
          assertThat(outOffsetIndex.getPageCount()).isEqualTo(inOffsetIndex.getPageCount());
          for (int k = 0; k < inOffsetIndex.getPageCount(); k++) {
            assertThat(outOffsetIndex.getFirstRowIndex(k)).isEqualTo(inOffsetIndex.getFirstRowIndex(k));
            assertThat(outOffsetIndex.getLastRowIndex(k, outBlockMeta.getRowCount()))
                .isEqualTo(inOffsetIndex.getLastRowIndex(k, inBlockMeta.getRowCount()));
            assertThat((long) inOffsets.get(k)).isEqualTo(inOffsetIndex.getOffset(k));
            assertThat((long) outOffsets.get(k)).isEqualTo(outOffsetIndex.getOffset(k));
          }
        }
      }
    }

    for (BlockMeta t3 : inBlocksMain) t3.reader.close();
    for (BlockMeta t3 : inBlocksJoined) t3.reader.close();
    for (BlockMeta t3 : outBlocks) t3.reader.close();
  }

  private List<Long> getOffsets(TransParquetFileReader reader, ColumnChunkMetaData chunk) throws IOException {
    List<Long> offsets = new ArrayList<>();
    reader.setStreamPosition(chunk.getStartingPos());
    long readValues = 0;
    long totalChunkValues = chunk.getValueCount();
    while (readValues < totalChunkValues) {
      long curOffset = reader.getPos();
      PageHeader pageHeader = reader.readPageHeader();
      switch (pageHeader.type) {
        case DICTIONARY_PAGE:
          rewriter.readBlock(pageHeader.getCompressed_page_size(), reader);
          break;
        case DATA_PAGE:
          DataPageHeader headerV1 = pageHeader.data_page_header;
          offsets.add(curOffset);
          rewriter.readBlock(pageHeader.getCompressed_page_size(), reader);
          readValues += headerV1.getNum_values();
          break;
        case DATA_PAGE_V2:
          DataPageHeaderV2 headerV2 = pageHeader.data_page_header_v2;
          offsets.add(curOffset);
          int rlLength = headerV2.getRepetition_levels_byte_length();
          rewriter.readBlock(rlLength, reader);
          int dlLength = headerV2.getDefinition_levels_byte_length();
          rewriter.readBlock(dlLength, reader);
          int payLoadLength = pageHeader.getCompressed_page_size() - rlLength - dlLength;
          rewriter.readBlock(payLoadLength, reader);
          readValues += headerV2.getNum_values();
          break;
        default:
          throw new IOException("Not recognized page type");
      }
    }
    return offsets;
  }

  private void validateCreatedBy() throws Exception {
    Set<String> createdBySet = new HashSet<>();
    List<EncryptionTestFile> inFiles =
        Stream.concat(inputFiles.stream(), inputFilesToJoin.stream()).collect(Collectors.toList());
    for (EncryptionTestFile inputFile : inFiles) {
      ParquetMetadata pmd = getFileMetaData(inputFile.getFileName(), null);
      createdBySet.add(pmd.getFileMetaData().getCreatedBy());
      assertThat(pmd.getFileMetaData().getKeyValueMetaData().get(ParquetRewriter.ORIGINAL_CREATED_BY_KEY))
          .isNull();
    }

    // Verify created_by from input files have been deduplicated
    Object[] inputCreatedBys = createdBySet.toArray();
    assertThat(inputCreatedBys).hasSize(1);

    // Verify created_by has been set
    FileMetaData outFMD = getFileMetaData(outputFile, null).getFileMetaData();
    final String createdBy = outFMD.getCreatedBy();
    assertThat(createdBy).isNotNull();
    assertThat(createdBy).isEqualTo(Version.FULL_VERSION);

    // Verify original.created.by has been set
    String inputCreatedBy = (String) inputCreatedBys[0];
    String originalCreatedBy = outFMD.getKeyValueMetaData().get(ParquetRewriter.ORIGINAL_CREATED_BY_KEY);
    assertThat(originalCreatedBy).isEqualTo(inputCreatedBy);
  }

  private void validateRowGroupRowCount() throws Exception {
    List<Long> inputRowCounts = new ArrayList<>();
    for (EncryptionTestFile inputFile : inputFiles) {
      ParquetMetadata inputPmd = getFileMetaData(inputFile.getFileName(), null);
      for (BlockMetaData blockMetaData : inputPmd.getBlocks()) {
        inputRowCounts.add(blockMetaData.getRowCount());
      }
    }

    List<Long> outputRowCounts = new ArrayList<>();
    ParquetMetadata outPmd = getFileMetaData(outputFile, null);
    for (BlockMetaData blockMetaData : outPmd.getBlocks()) {
      outputRowCounts.add(blockMetaData.getRowCount());
    }

    assertThat(outputRowCounts).isEqualTo(inputRowCounts);
  }

  private Map<ColumnPath, List<BloomFilter>> allInputBloomFilters() throws Exception {
    Map<ColumnPath, List<BloomFilter>> inputBloomFilters = new HashMap<>();
    List<EncryptionTestFile> files =
        Stream.concat(inputFiles.stream(), inputFilesToJoin.stream()).collect(Collectors.toList());
    for (EncryptionTestFile inputFile : files) {
      Map<ColumnPath, List<BloomFilter>> bloomFilters = allBloomFilters(inputFile.getFileName(), null);
      for (Map.Entry<ColumnPath, List<BloomFilter>> entry : bloomFilters.entrySet()) {
        List<BloomFilter> bloomFilterList = inputBloomFilters.getOrDefault(entry.getKey(), new ArrayList<>());
        bloomFilterList.addAll(entry.getValue());
        inputBloomFilters.put(entry.getKey(), bloomFilterList);
      }
    }

    return inputBloomFilters;
  }

  private Map<ColumnPath, List<BloomFilter>> allOutputBloomFilters(FileDecryptionProperties fileDecryptionProperties)
      throws Exception {
    return allBloomFilters(outputFile, fileDecryptionProperties);
  }

  private Map<ColumnPath, List<BloomFilter>> allBloomFilters(
      String path, FileDecryptionProperties fileDecryptionProperties) throws Exception {
    Map<ColumnPath, List<BloomFilter>> allBloomFilters = new HashMap<>();
    ParquetReadOptions readOptions = ParquetReadOptions.builder()
        .withDecryption(fileDecryptionProperties)
        .build();
    InputFile inputFile = HadoopInputFile.fromPath(new Path(path), conf);
    try (TransParquetFileReader reader = new TransParquetFileReader(inputFile, readOptions)) {
      ParquetMetadata metadata = reader.getFooter();
      for (BlockMetaData blockMetaData : metadata.getBlocks()) {
        for (ColumnChunkMetaData columnChunkMetaData : blockMetaData.getColumns()) {
          BloomFilter bloomFilter = reader.readBloomFilter(columnChunkMetaData);
          if (bloomFilter != null) {
            List<BloomFilter> bloomFilterList =
                allBloomFilters.getOrDefault(columnChunkMetaData.getPath(), new ArrayList<>());
            bloomFilterList.add(bloomFilter);
            allBloomFilters.put(columnChunkMetaData.getPath(), bloomFilterList);
          }
        }
      }
    }

    return allBloomFilters;
  }

  private RewriteOptions.Builder createBuilder(List<Path> inputPaths) throws IOException {
    return createBuilder(inputPaths, new ArrayList<>(), false);
  }

  private RewriteOptions.Builder createBuilder(
      List<Path> inputPathsL, List<Path> inputPathsR, boolean overwriteInputWithJoinColumns) throws IOException {
    RewriteOptions.Builder builder;
    if (usingHadoop) {
      Path outputPath = new Path(outputFile);
      builder = new RewriteOptions.Builder(conf, inputPathsL, inputPathsR, outputPath);
    } else {
      OutputFile outputPath = HadoopOutputFile.fromPath(new Path(outputFile), conf);
      List<InputFile> inputsL = inputPathsL.stream()
          .map(p -> HadoopInputFile.fromPathUnchecked(p, conf))
          .collect(Collectors.toList());
      List<InputFile> inputsR = inputPathsR.stream()
          .map(p -> HadoopInputFile.fromPathUnchecked(p, conf))
          .collect(Collectors.toList());
      builder = new RewriteOptions.Builder(parquetConf, inputsL, inputsR, outputPath);
    }
    builder.overwriteInputWithJoinColumns(overwriteInputWithJoinColumns);
    return builder;
  }

  private void validateSchemaWithGenderColumnPruned(boolean addJoinedColumn) throws IOException {
    MessageType expectSchema = new MessageType(
        "schema",
        new PrimitiveType(OPTIONAL, INT64, "DocId"),
        new PrimitiveType(REQUIRED, BINARY, "Name"),
        new PrimitiveType(REPEATED, FLOAT, "FloatFraction"),
        new PrimitiveType(OPTIONAL, DOUBLE, "DoubleFraction"),
        new GroupType(
            OPTIONAL,
            "Links",
            new PrimitiveType(REPEATED, BINARY, "Backward"),
            new PrimitiveType(REPEATED, BINARY, "Forward")));
    if (addJoinedColumn) {
      expectSchema = expectSchema.union(new MessageType("schema", new PrimitiveType(OPTIONAL, INT64, "Age")));
    }
    MessageType actualSchema = ParquetFileReader.readFooter(
            conf, new Path(outputFile), ParquetMetadataConverter.NO_FILTER)
        .getFileMetaData()
        .getSchema();
    assertThat(actualSchema).isEqualTo(expectSchema);
  }

  private void addGzipInputFile() {
    if (!inputFiles.contains(gzipEncryptionTestFileWithoutBloomFilterColumn)) {
      inputFiles.add(this.gzipEncryptionTestFileWithoutBloomFilterColumn);
    }
  }

  private void addUncompressedInputFile() {
    if (!inputFiles.contains(uncompressedEncryptionTestFileWithoutBloomFilterColumn)) {
      inputFiles.add(uncompressedEncryptionTestFileWithoutBloomFilterColumn);
    }
  }
}
