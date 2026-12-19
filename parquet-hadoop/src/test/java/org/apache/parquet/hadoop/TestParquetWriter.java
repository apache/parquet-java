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

import static org.apache.parquet.column.Encoding.DELTA_BYTE_ARRAY;
import static org.apache.parquet.column.Encoding.PLAIN;
import static org.apache.parquet.column.Encoding.PLAIN_DICTIONARY;
import static org.apache.parquet.column.Encoding.RLE_DICTIONARY;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.format.converter.ParquetMetadataConverter.NO_FILTER;
import static org.apache.parquet.hadoop.ParquetFileReader.readFooter;
import static org.apache.parquet.hadoop.TestUtils.enforceEmptyDir;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.GZIP;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.ZSTD;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.MessageTypeParser.parseMessageType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Offset.offset;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import net.openhft.hashing.LongHashFunction;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.bytes.TrackingByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.crypto.AesCipher;
import org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.parquet.crypto.DecryptionKeyRetrieverMock;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.InternalColumnDecryptionSetup;
import org.apache.parquet.crypto.InternalFileDecryptor;
import org.apache.parquet.crypto.ModuleCipherFactory;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.GroupFactory;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.DelegatingPositionOutputStream;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.InvalidSchemaException;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class TestParquetWriter {

  private static String randomAlphabetic(int length) {
    String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    ThreadLocalRandom random = ThreadLocalRandom.current();
    char[] chars = new char[length];
    for (int i = 0; i < length; i++) {
      chars[i] = alphabet.charAt(random.nextInt(alphabet.length()));
    }
    return new String(chars);
  }

  /**
   * A test OutputFile implementation to validate the scenario of an OutputFile is implemented by an API client.
   */
  private static class TestOutputFile implements OutputFile {

    private final OutputFile outputFile;

    TestOutputFile(Path path, Configuration conf) throws IOException {
      outputFile = HadoopOutputFile.fromPath(path, conf);
    }

    @Override
    public PositionOutputStream create(long blockSizeHint) throws IOException {
      return outputFile.create(blockSizeHint);
    }

    @Override
    public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
      return outputFile.createOrOverwrite(blockSizeHint);
    }

    @Override
    public boolean supportsBlockSize() {
      return outputFile.supportsBlockSize();
    }

    @Override
    public long defaultBlockSize() {
      return outputFile.defaultBlockSize();
    }
  }

  private TrackingByteBufferAllocator allocator;

  @BeforeEach
  public void initAllocator() {
    allocator = TrackingByteBufferAllocator.wrap(new HeapByteBufferAllocator());
  }

  @AfterEach
  public void closeAllocator() {
    allocator.close();
  }

  @Test
  public void test() throws Exception {
    Configuration conf = new Configuration();
    Path root = new Path("target/tests/TestParquetWriter/");
    enforceEmptyDir(conf, root);
    MessageType schema = parseMessageType("message test { "
        + "required binary binary_field; "
        + "required int32 int32_field; "
        + "required int64 int64_field; "
        + "required boolean boolean_field; "
        + "required float float_field; "
        + "required double double_field; "
        + "required fixed_len_byte_array(3) flba_field; "
        + "required int96 int96_field; "
        + "} ");
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory f = new SimpleGroupFactory(schema);
    Map<String, Encoding> expected = new HashMap<String, Encoding>();
    expected.put("10-" + PARQUET_1_0, PLAIN_DICTIONARY);
    expected.put("1000-" + PARQUET_1_0, PLAIN);
    expected.put("10-" + PARQUET_2_0, RLE_DICTIONARY);
    expected.put("1000-" + PARQUET_2_0, DELTA_BYTE_ARRAY);
    for (int modulo : List.of(10, 1000)) {
      for (WriterVersion version : WriterVersion.values()) {
        Path file = new Path(root, version.name() + "_" + modulo);
        ParquetWriter<Group> writer = ExampleParquetWriter.builder(new TestOutputFile(file, conf))
            .withAllocator(allocator)
            .withCompressionCodec(UNCOMPRESSED)
            .withRowGroupSize(1024)
            .withPageSize(1024)
            .withDictionaryPageSize(512)
            .enableDictionaryEncoding()
            .withValidation(false)
            .withWriterVersion(version)
            .withConf(conf)
            .build();
        for (int i = 0; i < 1000; i++) {
          writer.write(f.newGroup()
              .append("binary_field", "test" + (i % modulo))
              .append("int32_field", 32)
              .append("int64_field", 64l)
              .append("boolean_field", true)
              .append("float_field", 1.0f)
              .append("double_field", 2.0d)
              .append("flba_field", "foo")
              .append("int96_field", Binary.fromConstantByteArray(new byte[12])));
        }
        writer.close();
        ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
            .withConf(conf)
            .build();
        for (int i = 0; i < 1000; i++) {
          Group group = reader.read();
          assertThat(group.getBinary("binary_field", 0).toStringUsingUTF8())
              .isEqualTo("test" + (i % modulo));
          assertThat(group.getInteger("int32_field", 0)).isEqualTo(32);
          assertThat(group.getLong("int64_field", 0)).isEqualTo(64l);
          assertThat(group.getBoolean("boolean_field", 0)).isEqualTo(true);
          assertThat(group.getFloat("float_field", 0)).isCloseTo(1.0f, offset(0.001f));
          assertThat(group.getDouble("double_field", 0)).isCloseTo(2.0d, offset(0.001));
          assertThat(group.getBinary("flba_field", 0).toStringUsingUTF8())
              .isEqualTo("foo");
          assertThat(group.getInt96("int96_field", 0)).isEqualTo(Binary.fromConstantByteArray(new byte[12]));
        }
        reader.close();
        ParquetMetadata footer = readFooter(conf, file, NO_FILTER);
        for (BlockMetaData blockMetaData : footer.getBlocks()) {
          for (ColumnChunkMetaData column : blockMetaData.getColumns()) {
            if (column.getPath().toDotString().equals("binary_field")) {
              String key = modulo + "-" + version;
              Encoding expectedEncoding = expected.get(key);
              assertThat(column.getEncodings())
                  .as(key + ":" + column.getEncodings() + " should contain " + expectedEncoding)
                  .contains(expectedEncoding);
            }
          }
        }
        assertThat(footer.getFileMetaData().getKeyValueMetaData().get(ParquetWriter.OBJECT_MODEL_NAME_PROP))
            .as("Object model property should be example")
            .isEqualTo("example");
      }
    }
  }

  @TempDir
  private java.nio.file.Path tempDir;

  @ParameterizedTest
  @CsvSource({"0,false", "1,false", "5,false", "0,true", "1,true", "5,true"})
  public void testDataSizeAfterClose(int records, boolean channelBacked) throws IOException {
    java.nio.file.Path file = tempDir.resolve("size.parquet");
    MessageType schema = parseMessageType("message test { required int32 value; }");
    OutputFile output = channelBacked ? channelOutputFile(file) : new LocalOutputFile(file);
    ParquetWriter<Group> writer = ExampleParquetWriter.builder(output)
        .withType(schema)
        .withAllocator(allocator)
        .withRowGroupRowCountLimit(2)
        .build();
    try (writer) {
      assertThat(writer.getDataSize()).isZero();
      SimpleGroupFactory factory = new SimpleGroupFactory(schema);
      for (int i = 0; i < records; i++) {
        writer.write(factory.newGroup().append("value", i));
      }
    }

    assertThat(writer.getDataSize()).isEqualTo(Files.size(file));
    writer.close();
    assertThat(writer.getDataSize()).isEqualTo(Files.size(file));

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(file.toUri()))
        .build()) {
      for (int i = 0; i < records; i++) {
        assertThat(reader.read().getInteger("value", 0)).isEqualTo(i);
      }
      assertThat(reader.read()).isNull();
    }
  }

  private static OutputFile channelOutputFile(java.nio.file.Path path) {
    return new LocalOutputFile(path) {
      @Override
      public PositionOutputStream create(long blockSizeHint) throws IOException {
        FileChannel channel = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        return new DelegatingPositionOutputStream(Channels.newOutputStream(channel)) {
          @Override
          public long getPos() throws IOException {
            return channel.position();
          }
        };
      }
    };
  }

  @Test
  public void testBadWriteSchema() throws IOException {
    Path path = tempPath("test.parquet");

    assertThatThrownBy(() -> ExampleParquetWriter.builder(path)
            .withAllocator(allocator)
            .withType(Types.buildMessage()
                .addField(new GroupType(REQUIRED, "invalid_group"))
                .named("invalid_message"))
            .build())
        .isInstanceOf(InvalidSchemaException.class)
        .hasMessageContaining("Cannot write a schema with an empty group");

    assertThat(tempDir.resolve("test.parquet"))
        .as("Should not create a file when schema is rejected")
        .doesNotExist();
  }

  // Testing the issue of PARQUET-1531 where writing null nested rows leads to empty pages if the page row count limit
  // is reached.
  @Test
  public void testNullValuesWithPageRowLimit() throws IOException {
    MessageType schema = Types.buildMessage()
        .optionalList()
        .optionalElement(BINARY)
        .as(stringType())
        .named("str_list")
        .named("msg");
    final int recordCount = 100;
    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);

    GroupFactory factory = new SimpleGroupFactory(schema);
    Group listNull = factory.newGroup();

    Path path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withPageRowCountLimit(10)
        .withConf(conf)
        .build()) {
      for (int i = 0; i < recordCount; ++i) {
        writer.write(listNull);
      }
    }

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      int readRecordCount = 0;
      for (Group group = reader.read(); group != null; group = reader.read()) {
        assertThat(group).asString().isEqualTo(listNull.toString());
        ++readRecordCount;
      }
      assertThat(readRecordCount)
          .as("Number of written records should be equal to the read one")
          .isEqualTo(recordCount);
    }
  }

  @Test
  public void testParquetFileWithBloomFilter() throws IOException {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("name")
        .named("msg");

    String[] testNames = {"hello", "parquet", "bloom", "filter"};
    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);

    GroupFactory factory = new SimpleGroupFactory(schema);
    Path path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withPageRowCountLimit(10)
        .withConf(conf)
        .withDictionaryEncoding(false)
        .withBloomFilterEnabled("name", true)
        .build()) {
      for (String testName : testNames) {
        writer.write(factory.newGroup().append("name", testName));
      }
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
      BlockMetaData blockMetaData = reader.getFooter().getBlocks().get(0);
      BloomFilter bloomFilter = reader.getBloomFilterDataReader(blockMetaData)
          .readBloomFilter(blockMetaData.getColumns().get(0));

      for (String name : testNames) {
        assertThat(bloomFilter.findHash(LongHashFunction.xx(0)
                .hashBytes(Binary.fromString(name).toByteBuffer())))
            .isTrue();
      }
    }
  }

  @Test
  public void testBloomFiltersKeepCollidingDotStringPathsDistinct() throws IOException {
    Map<ColumnPath, BloomFilter> bloomFilters = writeBloomFiltersForCollidingPaths();
    BloomFilter topLevelBloom = bloomFilters.get(ColumnPath.get("a.b"));
    BloomFilter nestedBloom = bloomFilters.get(ColumnPath.get("a", "b"));
    assertThat(topLevelBloom).isNotNull();
    assertThat(nestedBloom).isNotNull();

    for (int valueId = 0; valueId < 10; valueId++) {
      long topLevelHash = LongHashFunction.xx(0)
          .hashBytes(Binary.fromString("top-" + valueId).toByteBuffer());
      long nestedHash = LongHashFunction.xx(0)
          .hashBytes(Binary.fromString("nested-" + valueId).toByteBuffer());
      assertThat(topLevelBloom.findHash(topLevelHash)).isTrue();
      assertThat(nestedBloom.findHash(nestedHash)).isTrue();
    }
  }

  private Map<ColumnPath, BloomFilter> writeBloomFiltersForCollidingPaths() throws IOException {
    // Parquet identifies columns by path components. These two paths are different:
    //
    //   top-level field named "a.b" -> ["a.b"]
    //   nested field "b" in "a"     -> ["a", "b"]
    //
    // Flattening either path with '.' produces the same string, "a.b". When Bloom filters are
    // stored in a map keyed by that flattened string, the second column overwrites the first
    // column's filter and both footer entries can be associated with the same filter.
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("a.b")
        .requiredGroup()
        .required(BINARY)
        .as(stringType())
        .named("b")
        .named("a")
        .named("msg");
    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);
    GroupFactory factory = new SimpleGroupFactory(schema);

    Path path = newTempPath();
    // Disable dictionary encoding so the writer emits a Bloom filter for each column. Use
    // disjoint value prefixes so the test can detect when one column receives the other's filter.
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withConf(conf)
        .withDictionaryEncoding(false)
        .withBloomFilterEnabled(true)
        .build()) {
      for (int i = 0; i < 100; i++) {
        int valueId = i % 10;
        Group group = factory.newGroup().append("a.b", "top-" + valueId);
        group.addGroup("a").append("b", "nested-" + valueId);
        writer.write(group);
      }
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
      BlockMetaData block = reader.getFooter().getBlocks().get(0);
      // Locate columns by their component-based ColumnPath. Using toDotString() here would repeat
      // the bug and make both columns indistinguishable to the test.
      ColumnChunkMetaData topLevelColumn = block.getColumns().stream()
          .filter(column -> column.getPath().equals(ColumnPath.get("a.b")))
          .findFirst()
          .orElseThrow();
      ColumnChunkMetaData nestedColumn = block.getColumns().stream()
          .filter(column -> column.getPath().equals(ColumnPath.get("a", "b")))
          .findFirst()
          .orElseThrow();
      // Different offsets prove that the footer references two separately serialized filters rather
      // than pointing both columns at whichever filter was inserted last.
      assertThat(topLevelColumn.getBloomFilterOffset()).isNotEqualTo(nestedColumn.getBloomFilterOffset());
      BloomFilter topLevelBloom = reader.readBloomFilter(topLevelColumn);
      BloomFilter nestedBloom = reader.readBloomFilter(nestedColumn);
      Map<ColumnPath, BloomFilter> bloomFilters = new HashMap<>();
      bloomFilters.put(ColumnPath.get("a.b"), topLevelBloom);
      bloomFilters.put(ColumnPath.get("a", "b"), nestedBloom);
      return bloomFilters;
    }
  }

  @Test
  public void testDictionaryReaderKeepsCollidingDotStringPathsDistinct() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("a.b")
        .requiredGroup()
        .required(BINARY)
        .as(stringType())
        .named("b")
        .named("a")
        .named("msg");
    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);
    GroupFactory factory = new SimpleGroupFactory(schema);

    Path path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withConf(conf)
        .withDictionaryEncoding(true)
        .build()) {
      for (int i = 0; i < 100; i++) {
        String suffix = (i % 2 == 0) ? "one" : "two";
        Group group = factory.newGroup().append("a.b", suffix);
        group.addGroup("a").append("b", "nested-" + suffix);
        writer.write(group);
      }
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
      ColumnDescriptor topLevelDescriptor = schema.getColumnDescription(new String[] {"a.b"});
      ColumnDescriptor nestedDescriptor = schema.getColumnDescription(new String[] {"a", "b"});
      DictionaryPageReadStore dictionaryReader = reader.getNextDictionaryReader();
      DictionaryPage topLevelPage = dictionaryReader.readDictionaryPage(topLevelDescriptor);
      DictionaryPage nestedPage = dictionaryReader.readDictionaryPage(nestedDescriptor);
      assertThat(topLevelPage).isNotNull();
      assertThat(nestedPage).isNotNull();

      Dictionary topLevelDictionary = topLevelPage.getEncoding().initDictionary(topLevelDescriptor, topLevelPage);
      Set<String> topLevelValues = new HashSet<>();
      for (int id = 0; id <= topLevelDictionary.getMaxId(); id++) {
        topLevelValues.add(topLevelDictionary.decodeToBinary(id).toStringUsingUTF8());
      }
      assertThat(topLevelValues).containsExactlyInAnyOrder("one", "two");

      Dictionary nestedDictionary = nestedPage.getEncoding().initDictionary(nestedDescriptor, nestedPage);
      Set<String> nestedValues = new HashSet<>();
      for (int id = 0; id <= nestedDictionary.getMaxId(); id++) {
        nestedValues.add(nestedDictionary.decodeToBinary(id).toStringUsingUTF8());
      }
      assertThat(nestedValues).containsExactlyInAnyOrder("nested-one", "nested-two");
    }
  }

  @Test
  public void testParquetFileWithBloomFilterWithFpp() throws IOException {
    int buildBloomFilterCount = 100000;
    double[] testFpps = {0.01, 0.05, 0.10, 0.15, 0.20, 0.25};
    int randomStrLen = 12;
    final int testBloomFilterCount = 200000;

    Set<String> distinctStringsForFileGenerate = new HashSet<>();
    while (distinctStringsForFileGenerate.size() < buildBloomFilterCount) {
      String str = randomAlphabetic(randomStrLen);
      distinctStringsForFileGenerate.add(str);
    }

    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("name")
        .named("msg");

    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);

    GroupFactory factory = new SimpleGroupFactory(schema);
    for (double testFpp : testFpps) {
      Path path = newTempPath();
      try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
          .withAllocator(allocator)
          .withPageRowCountLimit(10)
          .withConf(conf)
          .withDictionaryEncoding(false)
          .withBloomFilterEnabled("name", true)
          .withBloomFilterNDV("name", buildBloomFilterCount)
          .withBloomFilterFPP("name", testFpp)
          .build()) {
        for (String str : distinctStringsForFileGenerate) {
          writer.write(factory.newGroup().append("name", str));
        }
      }

      try (ParquetFileReader reader =
          ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
        BlockMetaData blockMetaData = reader.getFooter().getBlocks().get(0);
        BloomFilter bloomFilter = reader.getBloomFilterDataReader(blockMetaData)
            .readBloomFilter(blockMetaData.getColumns().get(0));

        // The false positive counts the number of times FindHash returns true.
        int falsePositive = 0;
        Set<String> distinctStringsForProbe = new HashSet<>();
        while (distinctStringsForProbe.size() < testBloomFilterCount) {
          String str = randomAlphabetic(randomStrLen - 1);
          if (distinctStringsForProbe.add(str)
              && bloomFilter.findHash(LongHashFunction.xx(0)
                  .hashBytes(Binary.fromString(str).toByteBuffer()))) {
            falsePositive++;
          }
        }
        // The false positive should be less than totalCount * fpp. Add 15% here for error space.
        double expectedFalsePositiveMaxCount = Math.floor(testBloomFilterCount * (testFpp * 1.15));
        assertThat(falsePositive).isGreaterThan(0).isLessThan((int) expectedFalsePositiveMaxCount);
      }
    }
  }

  /**
   * If `parquet.bloom.filter.max.bytes` is set, the bytes size of bloom filter should not
   * be larger than this value
   */
  @Test
  public void testBloomFilterMaxBytesSize() throws IOException {
    Set<String> distinctStrings = new HashSet<>();
    while (distinctStrings.size() < 1000) {
      String str = randomAlphabetic(10);
      distinctStrings.add(str);
    }
    int maxBloomFilterBytes = 1024 * 1024 + 1;
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("name")
        .named("msg");
    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);
    GroupFactory factory = new SimpleGroupFactory(schema);
    Path path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withConf(conf)
        .withDictionaryEncoding(false)
        .withBloomFilterEnabled("name", true)
        .withMaxBloomFilterBytes(maxBloomFilterBytes)
        .build()) {
      java.util.Iterator<String> iterator = distinctStrings.iterator();
      while (iterator.hasNext()) {
        writer.write(factory.newGroup().append("name", iterator.next()));
      }
    }
    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
      BlockMetaData blockMetaData = reader.getFooter().getBlocks().get(0);
      BloomFilter bloomFilter = reader.getBloomFilterDataReader(blockMetaData)
          .readBloomFilter(blockMetaData.getColumns().get(0));
      assertThat(bloomFilter.getBitsetSize()).isEqualTo(maxBloomFilterBytes);
    }
  }

  @Test
  public void testParquetFileWritesExpectedNumberOfBlocks() throws IOException {
    testParquetFileNumberOfBlocks(
        ParquetProperties.DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK,
        ParquetProperties.DEFAULT_MAXIMUM_RECORD_COUNT_FOR_CHECK,
        new Configuration(),
        1);
    testParquetFileNumberOfBlocks(1, 1, new Configuration(), 3);

    Configuration conf = new Configuration();
    ParquetOutputFormat.setBlockRowCountLimit(conf, 1);
    testParquetFileNumberOfBlocks(
        ParquetProperties.DEFAULT_MINIMUM_RECORD_COUNT_FOR_CHECK,
        ParquetProperties.DEFAULT_MAXIMUM_RECORD_COUNT_FOR_CHECK,
        conf,
        3);
  }

  @Test
  public void testExtraMetaData() throws Exception {
    final Configuration conf = new Configuration();
    final Path testDir = tempPath("extra-metadata");

    final MessageType schema = parseMessageType("message test { required int32 int32_field; }");
    GroupWriteSupport.setSchema(schema, conf);
    final SimpleGroupFactory f = new SimpleGroupFactory(schema);

    for (WriterVersion version : WriterVersion.values()) {
      final Path filePath = new Path(testDir, version.name());
      final ParquetWriter<Group> writer = ExampleParquetWriter.builder(new TestOutputFile(filePath, conf))
          .withConf(conf)
          .withExtraMetaData(ImmutableMap.of("simple-key", "some-value-1", "nested.key", "some-value-2"))
          .build();
      for (int i = 0; i < 1000; i++) {
        writer.write(f.newGroup().append("int32_field", 32));
      }
      writer.close();

      final ParquetFileReader reader =
          ParquetFileReader.open(HadoopInputFile.fromPath(filePath, new Configuration()));
      assertThat(reader.readNextRowGroup().getRowCount()).isEqualTo(1000);
      assertThat(reader.getFileMetaData().getKeyValueMetaData())
          .isEqualTo(ImmutableMap.of(
              "simple-key",
              "some-value-1",
              "nested.key",
              "some-value-2",
              ParquetWriter.OBJECT_MODEL_NAME_PROP,
              "example"));

      reader.close();
    }
  }

  @Test
  public void testFailsOnConflictingExtraMetaDataKey() throws Exception {
    final Configuration conf = new Configuration();
    final Path testDir = tempPath("conflicting-metadata");

    final MessageType schema = parseMessageType("message test { required int32 int32_field; }");
    GroupWriteSupport.setSchema(schema, conf);

    for (WriterVersion version : WriterVersion.values()) {
      final Path filePath = new Path(testDir, version.name());

      assertThatThrownBy(() -> ExampleParquetWriter.builder(new TestOutputFile(filePath, conf))
              .withConf(conf)
              .withExtraMetaData(ImmutableMap.of(ParquetWriter.OBJECT_MODEL_NAME_PROP, "some-value-3"))
              .build())
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Cannot overwrite metadata key " + ParquetWriter.OBJECT_MODEL_NAME_PROP);
    }
  }

  private void testParquetFileNumberOfBlocks(
      int minRowCountForPageSizeCheck,
      int maxRowCountForPageSizeCheck,
      Configuration conf,
      int expectedNumberOfBlocks)
      throws IOException {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("str")
        .named("msg");

    GroupWriteSupport.setSchema(schema, conf);

    Path path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withConf(conf)
        .withRowGroupRowCountLimit(ParquetOutputFormat.getBlockRowCountLimit(conf))
        // Set row group size to 1, to make sure we flush every time when
        // minRowCountForPageSizeCheck or maxRowCountForPageSizeCheck is exceeded
        .withRowGroupSize(1)
        .withMinRowCountForPageSizeCheck(minRowCountForPageSizeCheck)
        .withMaxRowCountForPageSizeCheck(maxRowCountForPageSizeCheck)
        .build()) {

      SimpleGroupFactory factory = new SimpleGroupFactory(schema);
      writer.write(factory.newGroup().append("str", "foo"));
      writer.write(factory.newGroup().append("str", "bar"));
      writer.write(factory.newGroup().append("str", "baz"));
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
      ParquetMetadata footer = reader.getFooter();
      assertThat(footer.getBlocks()).hasSize(expectedNumberOfBlocks);
    }
  }

  @Test
  public void testSizeStatisticsAndStatisticsControl() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .named("string_field")
        .required(BOOLEAN)
        .named("boolean_field")
        .required(INT32)
        .named("int32_field")
        .named("test_schema");

    SimpleGroupFactory factory = new SimpleGroupFactory(schema);

    // Create test data
    Group group = factory.newGroup()
        .append("string_field", "test")
        .append("boolean_field", true)
        .append("int32_field", 42);

    // Test global disable
    Path path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withSizeStatisticsEnabled(false)
        .withStatisticsEnabled(false) // Disable column statistics globally
        .build()) {
      writer.write(group);
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
      // Verify size statistics are disabled globally
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        for (ColumnChunkMetaData column : block.getColumns()) {
          assertThat(column.getStatistics().isEmpty()).isTrue(); // Make sure there is no column statistics
          assertThat(column.getSizeStatistics()).isNull();
        }
      }
    }

    // Test column-specific control
    path = newTempPath();
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withSizeStatisticsEnabled(true) // enable globally
        .withSizeStatisticsEnabled("boolean_field", false) // disable for specific column
        .withStatisticsEnabled("boolean_field", false) // disable column statistics
        .build()) {
      writer.write(group);
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
      // Verify size statistics are enabled for all columns except boolean_field
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        for (ColumnChunkMetaData column : block.getColumns()) {
          if (column.getPath().toDotString().equals("boolean_field")) {
            assertThat(column.getSizeStatistics()).isNull();
            assertThat(column.getStatistics().isEmpty()).isTrue();
          } else {
            assertThat(column.getSizeStatistics().isValid()).isTrue();
            assertThat(column.getStatistics().isEmpty()).isFalse();
          }
        }
      }
    }
  }

  @Test
  public void testByteStreamSplitEncodingControl() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(FLOAT)
        .named("float_field")
        .required(INT32)
        .named("int32_field")
        .named("test_schema");

    Path path = newTempPath();
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withByteStreamSplitEncoding(true)
        .withByteStreamSplitEncoding("int32_field", true)
        .build()) {
      writer.write(factory.newGroup().append("float_field", 0.3f).append("int32_field", 42));
    }

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        for (ColumnChunkMetaData column : block.getColumns()) {
          assertThat(column.getEncodings()).contains(Encoding.BYTE_STREAM_SPLIT);
        }
      }
    }

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      Group group = reader.read();
      assertThat(group.getFloat("float_field", 0)).isEqualTo(0.3f);
      assertThat(group.getInteger("int32_field", 0)).isEqualTo(42);
    }
  }

  @Test
  public void testV2WriteAllNullValues() throws Exception {
    testV2WriteAllNullValues(null, null);
  }

  @Test
  public void testV2WriteAllNullValuesWithEncrypted() throws Exception {
    byte[] footerEncryptionKey = "0123456789012345".getBytes();
    byte[] columnEncryptionKey = "1234567890123450".getBytes();

    String footerEncryptionKeyID = "kf";
    String columnEncryptionKeyID = "kc";

    ColumnEncryptionProperties columnProperties = ColumnEncryptionProperties.builder("float")
        .withKey(columnEncryptionKey)
        .withKeyID(columnEncryptionKeyID)
        .build();

    Map<ColumnPath, ColumnEncryptionProperties> columnPropertiesMap = new HashMap<>();
    columnPropertiesMap.put(columnProperties.getPath(), columnProperties);

    FileEncryptionProperties encryptionProperties = FileEncryptionProperties.builder(footerEncryptionKey)
        .withFooterKeyID(footerEncryptionKeyID)
        .withEncryptedColumns(columnPropertiesMap)
        .build();

    DecryptionKeyRetrieverMock decryptionKeyRetrieverMock = new DecryptionKeyRetrieverMock()
        .putKey(footerEncryptionKeyID, footerEncryptionKey)
        .putKey(columnEncryptionKeyID, columnEncryptionKey);
    FileDecryptionProperties decryptionProperties = FileDecryptionProperties.builder()
        .withKeyRetriever(decryptionKeyRetrieverMock)
        .build();

    testV2WriteAllNullValues(encryptionProperties, decryptionProperties);
  }

  private void testV2WriteAllNullValues(
      FileEncryptionProperties encryptionProperties, FileDecryptionProperties decryptionProperties)
      throws Exception {
    MessageType schema = Types.buildMessage().optional(FLOAT).named("float").named("msg");

    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);

    Path path = newTempPath();

    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    Group nullValue = factory.newGroup();
    int recordCount = 10;

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withConf(conf)
        .withWriterVersion(WriterVersion.PARQUET_2_0)
        .withDictionaryEncoding(false)
        .withEncryption(encryptionProperties)
        .build()) {
      for (int i = 0; i < recordCount; i++) {
        writer.write(nullValue);
      }
    }

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
        .withDecryption(decryptionProperties)
        .build()) {
      int readRecordCount = 0;
      for (Group group = reader.read(); group != null; group = reader.read()) {
        assertThat(group).asString().isEqualTo(nullValue.toString());
        ++readRecordCount;
      }
      assertThat(readRecordCount)
          .as("Number of written records should be equal to the read one")
          .isEqualTo(recordCount);
    }

    ParquetReadOptions options = ParquetReadOptions.builder()
        .withDecryption(decryptionProperties)
        .build();
    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf), options)) {
      BlockMetaData blockMetaData = reader.getFooter().getBlocks().get(0);
      reader.f.seek(blockMetaData.getStartingPos());

      if (decryptionProperties != null) {
        InternalFileDecryptor fileDecryptor =
            reader.getFooter().getFileMetaData().getFileDecryptor();
        InternalColumnDecryptionSetup columnDecryptionSetup =
            fileDecryptor.getColumnSetup(ColumnPath.fromDotString("float"));
        byte[] dataPageHeaderAAD = AesCipher.createModuleAAD(
            fileDecryptor.getFileAAD(), ModuleCipherFactory.ModuleType.DataPageHeader, 0, 0, 0);
        PageHeader pageHeader =
            Util.readPageHeader(reader.f, columnDecryptionSetup.getMetaDataDecryptor(), dataPageHeaderAAD);
        assertThat(pageHeader.getData_page_header_v2().isIs_compressed())
            .isFalse();
      } else {
        PageHeader pageHeader = Util.readPageHeader(reader.f);
        assertThat(pageHeader.getData_page_header_v2().isIs_compressed())
            .isFalse();
      }
    }
  }

  @Test
  public void testParquetWriterConfiguringOutputFile() throws IOException {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("name")
        .named("msg");

    Configuration conf = new Configuration();
    GroupWriteSupport.setSchema(schema, conf);

    GroupFactory factory = new SimpleGroupFactory(schema);
    Path path = newTempPath();
    OutputFile outputFile = new TestOutputFile(path, conf);

    String[] testNames = {"new", "writer", "builder", "without", "file"};
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder()
        .withFile(outputFile)
        .withConf(conf)
        .build()) {
      for (String testName : testNames) {
        writer.write(factory.newGroup().append("name", testName));
      }
    }
    ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build();
    assertThat(reader.read().getBinary("name", 0).toStringUsingUTF8()).isEqualTo("new");
    assertThat(reader.read().getBinary("name", 0).toStringUsingUTF8()).isEqualTo("writer");
    assertThat(reader.read().getBinary("name", 0).toStringUsingUTF8()).isEqualTo("builder");
    assertThat(reader.read().getBinary("name", 0).toStringUsingUTF8()).isEqualTo("without");
    assertThat(reader.read().getBinary("name", 0).toStringUsingUTF8()).isEqualTo("file");
  }

  @Test
  public void testParquetWriterBuilderOutputFileCanNotBeNull() throws IOException {
    assertThatThrownBy(() -> ExampleParquetWriter.builder().withFile(null).build())
        .isInstanceOf(NullPointerException.class)
        .hasMessage("file cannot be null");
  }

  @Test
  public void testParquetWriterBuilderValidatesThatOutputFileIsSet() throws IOException {
    assertThatThrownBy(() -> ExampleParquetWriter.builder().build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("File or Path must be set");
  }

  @Test
  public void testParquetWriterBuilderCanNotConfigurePathAndFile() throws IOException {
    Path path = newTempPath();
    Configuration conf = new Configuration();
    OutputFile outputFile = new TestOutputFile(path, conf);
    assertThatThrownBy(() ->
            ExampleParquetWriter.builder(path).withFile(outputFile).build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot set both path and file");
  }

  @Test
  public void perColumnCodecOverridesDefaultForOneColumn() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withType(schema)
        .withCompressionCodec(SNAPPY)
        .withCompressionCodec("col_a", ZSTD)
        .build()) {
      SimpleGroupFactory f = new SimpleGroupFactory(schema);
      writer.write(f.newGroup().append("col_a", "hello").append("col_b", 1));
    }

    ParquetMetadata footer = readFooter(new Configuration(), path, NO_FILTER);
    Map<String, CompressionCodecName> codecs = new HashMap<>();
    for (ColumnChunkMetaData col : footer.getBlocks().get(0).getColumns()) {
      codecs.put(col.getPath().toDotString(), col.getCodec());
    }
    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(SNAPPY);
  }

  @Test
  public void perColumnCodecDefaultUsedWhenNoOverride() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withType(schema)
        .withCompressionCodec(GZIP)
        .build()) {
      SimpleGroupFactory f = new SimpleGroupFactory(schema);
      writer.write(f.newGroup().append("col_a", "hello").append("col_b", 1));
    }

    ParquetMetadata footer = readFooter(new Configuration(), path, NO_FILTER);
    for (ColumnChunkMetaData col : footer.getBlocks().get(0).getColumns()) {
      assertThat(col.getCodec())
          .as("Column " + col.getPath().toDotString() + " should use default codec")
          .isEqualTo(GZIP);
    }
  }

  @Test
  public void perColumnLevelDataRoundTrips() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withType(schema)
        .withCompressionCodec(SNAPPY)
        .withCompressionCodec("col_a", ZSTD)
        .withCompressionLevel("col_a", 1)
        .build()) {
      SimpleGroupFactory f = new SimpleGroupFactory(schema);
      writer.write(f.newGroup().append("col_a", "hello").append("col_b", 42));
    }

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      Group group = reader.read();
      assertThat(group.getBinary("col_a", 0).toStringUsingUTF8()).isEqualTo("hello");
      assertThat(group.getInteger("col_b", 0)).isEqualTo(42);
      assertThat(reader.read()).isNull();
    }

    ParquetMetadata footer = readFooter(new Configuration(), path, NO_FILTER);
    Map<String, CompressionCodecName> codecs = new HashMap<>();
    for (ColumnChunkMetaData col : footer.getBlocks().get(0).getColumns()) {
      codecs.put(col.getPath().toDotString(), col.getCodec());
    }
    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(SNAPPY);
  }

  @Test
  public void perColumnLevelInvalidZstdLevelThrows() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .named("test");
    Path path = newTempPath();

    // ZSTD only supports levels 1-22; level 23 is invalid
    assertThatThrownBy(() -> {
          try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
              .withAllocator(allocator)
              .withType(schema)
              .withCompressionCodec("col_a", ZSTD)
              .withCompressionLevel("col_a", 23)
              .build()) {
            // exception expected before first write
          }
        })
        .isInstanceOf(BadConfigurationException.class)
        .hasMessageContaining("23");
  }

  @Test
  public void perColumnLevelInvalidLevelThrows() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .named("test");
    Path path = newTempPath();

    // GZIP only supports levels -1 (default) through 9; level 10 is invalid
    assertThatThrownBy(() -> {
          try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
              .withAllocator(allocator)
              .withType(schema)
              .withCompressionCodec("col_a", GZIP)
              .withCompressionLevel("col_a", 10)
              .build()) {
            // exception expected before first write
          }
        })
        .isInstanceOf(BadConfigurationException.class)
        .hasMessageContaining("10");
  }

  @Test
  public void perColumnLevelDifferentLevelsPerColumnDataRoundTrips() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(BINARY)
        .as(stringType())
        .named("col_b")
        .named("test");
    Path path = newTempPath();

    // Both columns use ZSTD (from default), but at different levels.
    // This exercises the level-only override path in resolveCompressor().
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withType(schema)
        .withCompressionCodec(ZSTD)
        .withCompressionLevel("col_a", 1)
        .withCompressionLevel("col_b", 10)
        .build()) {
      SimpleGroupFactory f = new SimpleGroupFactory(schema);
      writer.write(f.newGroup().append("col_a", "fast").append("col_b", "best"));
    }

    // Both columns must report ZSTD in the footer
    ParquetMetadata footer = readFooter(new Configuration(), path, NO_FILTER);
    for (ColumnChunkMetaData col : footer.getBlocks().get(0).getColumns()) {
      assertThat(col.getCodec())
          .as("Column " + col.getPath().toDotString() + " should use ZSTD")
          .isEqualTo(ZSTD);
    }

    // Data must survive the round-trip at both levels
    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      Group group = reader.read();
      assertThat(group.getBinary("col_a", 0).toStringUsingUTF8()).isEqualTo("fast");
      assertThat(group.getBinary("col_b", 0).toStringUsingUTF8()).isEqualTo("best");
      assertThat(reader.read()).isNull();
    }
  }

  @Test
  public void perColumnCodecAllColumnsOverridden() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withType(schema)
        .withCompressionCodec(SNAPPY)
        .withCompressionCodec("col_a", ZSTD)
        .withCompressionCodec("col_b", GZIP)
        .build()) {
      SimpleGroupFactory f = new SimpleGroupFactory(schema);
      writer.write(f.newGroup().append("col_a", "hello").append("col_b", 1));
    }

    ParquetMetadata footer = readFooter(new Configuration(), path, NO_FILTER);
    Map<String, CompressionCodecName> codecs = new HashMap<>();
    for (ColumnChunkMetaData col : footer.getBlocks().get(0).getColumns()) {
      codecs.put(col.getPath().toDotString(), col.getCodec());
    }
    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(GZIP);
  }

  @Test
  public void testNoFlushAfterException() throws Exception {
    final Path file = new Path(tempPath("abort-test"), "test.parquet");

    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .named("binary_field")
        .required(INT32)
        .named("int32_field")
        .named("test_schema_abort");
    Configuration conf = new Configuration();

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(file.toString()))
        .withAllocator(allocator)
        .withType(schema)
        .build()) {

      SimpleGroupFactory f = new SimpleGroupFactory(schema);
      writer.write(f.newGroup().append("binary_field", "hello").append("int32_field", 123));

      Field internalWriterField = ParquetWriter.class.getDeclaredField("writer");
      internalWriterField.setAccessible(true);
      Object internalWriter = internalWriterField.get(writer);

      Field abortedField = internalWriter.getClass().getDeclaredField("aborted");
      abortedField.setAccessible(true);
      abortedField.setBoolean(internalWriter, true);
      writer.close();
    }

    // After closing, check that no data was written to the file
    FileSystem fs = file.getFileSystem(conf);
    if (fs.exists(file)) {
      assertThat(fs.getFileStatus(file).getLen()).isZero();
    }
  }

  @Test
  public void outputFormatSetColumnCompressionOverridesDefaultForOneColumn() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();
    Job job = Job.getInstance();
    ParquetOutputFormat.setColumnCompression(job, "col_a", ZSTD);

    Map<String, CompressionCodecName> codecs = writeAndReadCodecsViaOutputFormat(schema, SNAPPY, job, path);

    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(SNAPPY);
  }

  @Test
  public void outputFormatSetColumnCompressionAllColumnsOverridden() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();
    Job job = Job.getInstance();
    ParquetOutputFormat.setColumnCompression(job, "col_a", ZSTD);
    ParquetOutputFormat.setColumnCompression(job, "col_b", GZIP);

    Map<String, CompressionCodecName> codecs = writeAndReadCodecsViaOutputFormat(schema, SNAPPY, job, path);

    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(GZIP);
  }

  @Test
  public void outputFormatSetColumnCompressionDefaultUsedWhenNotSet() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();
    Job job = Job.getInstance();

    Map<String, CompressionCodecName> codecs = writeAndReadCodecsViaOutputFormat(schema, GZIP, job, path);

    assertThat(codecs.get("col_a")).isEqualTo(GZIP);
    assertThat(codecs.get("col_b")).isEqualTo(GZIP);
  }

  @Test
  public void outputFormatSetColumnCompressionLevelWithCodecDataRoundTrips() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(INT32)
        .named("col_b")
        .named("test");
    Path path = newTempPath();
    Job job = Job.getInstance();
    ParquetOutputFormat.setColumnCompression(job, "col_a", ZSTD);
    ParquetOutputFormat.setColumnCompressionLevel(job, "col_a", 1);

    Map<String, CompressionCodecName> codecs = writeAndReadCodecsViaOutputFormat(schema, SNAPPY, job, path);
    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(SNAPPY);

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      Group group = reader.read();
      assertThat(group.getBinary("col_a", 0).toStringUsingUTF8()).isEqualTo("hello");
      assertThat(group.getInteger("col_b", 0)).isEqualTo(42);
      assertThat(reader.read()).isNull();
    }
  }

  @Test
  public void outputFormatSetColumnCompressionLevelDifferentLevelsPerColumn() throws Exception {
    MessageType schema = Types.buildMessage()
        .required(BINARY)
        .as(stringType())
        .named("col_a")
        .required(BINARY)
        .as(stringType())
        .named("col_b")
        .named("test");
    Path path = newTempPath();
    Job job = Job.getInstance();
    ParquetOutputFormat.setColumnCompressionLevel(job, "col_a", 1);
    ParquetOutputFormat.setColumnCompressionLevel(job, "col_b", 10);

    Map<String, CompressionCodecName> codecs = writeAndReadCodecsViaOutputFormat(schema, ZSTD, job, path);
    assertThat(codecs.get("col_a")).isEqualTo(ZSTD);
    assertThat(codecs.get("col_b")).isEqualTo(ZSTD);

    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      Group group = reader.read();
      assertThat(group.getBinary("col_a", 0).toStringUsingUTF8()).isEqualTo("hello");
      assertThat(group.getBinary("col_b", 0).toStringUsingUTF8()).isEqualTo("fast");
      assertThat(reader.read()).isNull();
    }
  }

  @SuppressWarnings("unchecked")
  private Map<String, CompressionCodecName> writeAndReadCodecsViaOutputFormat(
      MessageType schema, CompressionCodecName defaultCodec, Job job, Path file) throws Exception {
    Configuration conf = job.getConfiguration();
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory f = new SimpleGroupFactory(schema);

    Group group = f.newGroup();
    for (int i = 0; i < schema.getFieldCount(); i++) {
      String name = schema.getFieldName(i);
      switch (schema.getType(i).asPrimitiveType().getPrimitiveTypeName()) {
        case BINARY:
          group.append(name, name.equals("col_a") ? "hello" : "fast");
          break;
        case INT32:
          group.append(name, 42);
          break;
        default:
          break;
      }
    }

    ParquetOutputFormat<Group> outputFormat = new ParquetOutputFormat<>(new GroupWriteSupport());
    RecordWriter<Void, Group> writer = outputFormat.getRecordWriter(conf, file, defaultCodec);
    writer.write(null, group);
    writer.close(null);

    ParquetMetadata footer = readFooter(conf, file, NO_FILTER);
    Map<String, CompressionCodecName> result = new HashMap<>();
    for (ColumnChunkMetaData col : footer.getBlocks().get(0).getColumns()) {
      result.put(col.getPath().toDotString(), col.getCodec());
    }
    return result;
  }

  @Test
  public void perColumnDictionaryPageSizeOverridesDefaultForOneColumn() throws Exception {
    Path path = newTempPath();

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withAllocator(allocator)
        .withType(DICTIONARY_SIZE_SCHEMA)
        .withDictionaryPageSize(SMALL_DICTIONARY_PAGE_SIZE)
        .withDictionaryPageSize("col_a", LARGE_DICTIONARY_PAGE_SIZE)
        .build()) {
      writeDictionarySizeRows(writer::write);
    }

    Map<String, Boolean> dictionaryEncoded = dictionaryEncodedColumns(path);
    assertThat(dictionaryEncoded.get("col_a")).isTrue();
    assertThat(dictionaryEncoded.get("col_b")).isFalse();
  }

  @Test
  public void outputFormatColumnDictionaryPageSizeOverridesDefaultForOneColumn() throws Exception {
    Path path = newTempPath();
    Configuration conf = new Configuration();
    conf.setInt(ParquetOutputFormat.DICTIONARY_PAGE_SIZE, SMALL_DICTIONARY_PAGE_SIZE);
    conf.setInt(ParquetOutputFormat.DICTIONARY_PAGE_SIZE + "#col_a", LARGE_DICTIONARY_PAGE_SIZE);
    GroupWriteSupport.setSchema(DICTIONARY_SIZE_SCHEMA, conf);

    RecordWriter<Void, Group> writer =
        new ParquetOutputFormat<>(new GroupWriteSupport()).getRecordWriter(conf, path, UNCOMPRESSED);
    try {
      writeDictionarySizeRows(group -> writer.write(null, group));
    } finally {
      writer.close(null);
    }

    Map<String, Boolean> dictionaryEncoded = dictionaryEncodedColumns(path);
    assertThat(dictionaryEncoded.get("col_a")).isTrue();
    assertThat(dictionaryEncoded.get("col_b")).isFalse();
  }

  private static final MessageType DICTIONARY_SIZE_SCHEMA = Types.buildMessage()
      .required(BINARY)
      .as(stringType())
      .named("col_a")
      .required(BINARY)
      .as(stringType())
      .named("col_b")
      .named("test");
  private static final int SMALL_DICTIONARY_PAGE_SIZE = 1024;
  private static final int LARGE_DICTIONARY_PAGE_SIZE = 1024 * 1024;

  @FunctionalInterface
  private interface GroupConsumer {
    void accept(Group group) throws Exception;
  }

  private static void writeDictionarySizeRows(GroupConsumer writer) throws Exception {
    SimpleGroupFactory factory = new SimpleGroupFactory(DICTIONARY_SIZE_SCHEMA);
    for (int i = 0; i < 10_000; i++) {
      String value = String.format("value-%04d", i % 1_000);
      writer.accept(factory.newGroup().append("col_a", value).append("col_b", value));
    }
  }

  private static Map<String, Boolean> dictionaryEncodedColumns(Path path) throws IOException {
    Map<String, Boolean> result = new HashMap<>();
    for (ColumnChunkMetaData col : readFooter(new Configuration(), path, NO_FILTER)
        .getBlocks()
        .get(0)
        .getColumns()) {
      result.put(col.getPath().toDotString(), col.hasDictionaryPage());
    }
    return result;
  }

  @Test
  public void testV2PageNullCountWithStatisticsDisabled() throws Exception {
    // Regression test: when using PARQUET_2_0 with statistics disabled on a nullable column,
    // DataPageHeaderV2.num_nulls must still contain the correct null count (not -1).
    MessageType schema = Types.buildMessage()
        .required(INT32)
        .named("id")
        .optional(BINARY)
        .as(stringType())
        .named("value")
        .named("test_schema");

    Path path = newTempPath();

    int totalRecords = 10;
    int expectedNulls = 4; // records where i % 3 == 0: i=0,3,6,9

    // Write with PARQUET_2_0 and statistics disabled on the nullable "value" column
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withWriterVersion(PARQUET_2_0)
        .withStatisticsEnabled("value", false)
        .withPageSize(1024 * 1024) // large page to keep all records in one page
        .build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(schema);
      for (int i = 0; i < totalRecords; i++) {
        Group group = factory.newGroup().append("id", i);
        if (i % 3 != 0) {
          group.append("value", "hello-" + i);
        }
        writer.write(group);
      }
    }

    // Read back the page-level metadata and verify num_nulls
    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, new Configuration()))) {
      MessageType fileSchema = reader.getFooter().getFileMetaData().getSchema();

      // Find the "value" column descriptor
      ColumnDescriptor valueColumn = fileSchema.getColumns().stream()
          .filter(c -> c.getPath()[0].equals("value"))
          .findFirst()
          .orElseThrow(() -> new AssertionError("Column 'value' not found"));

      PageReadStore rowGroup = reader.readNextRowGroup();
      PageReader pageReader = rowGroup.getPageReader(valueColumn);
      DataPage page = pageReader.readPage();

      // Verify it's a V2 page (because we used PARQUET_2_0)
      assertThat(page)
          .as("PARQUET_2_0 writer should produce DataPageV2 pages, got: "
              + page.getClass().getSimpleName())
          .isInstanceOf(DataPageV2.class);

      DataPageV2 pageV2 = (DataPageV2) page;
      assertThat(pageV2.getNullCount())
          .as("DataPageV2.num_nulls should be the actual null count even when statistics are disabled")
          .isEqualTo(expectedNulls);
    }
  }

  private Path newTempPath() {
    return new Path(
        tempDir.resolve(java.util.UUID.randomUUID() + ".parquet").toUri());
  }

  private Path tempPath(String name) {
    return new Path(tempDir.resolve(name).toUri());
  }
}
