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
package org.apache.parquet.io;

import static org.apache.parquet.example.Paper.pr1;
import static org.apache.parquet.example.Paper.pr2;
import static org.apache.parquet.example.Paper.r1;
import static org.apache.parquet.example.Paper.r2;
import static org.apache.parquet.example.Paper.schema;
import static org.apache.parquet.example.Paper.schema2;
import static org.apache.parquet.filter.ColumnPredicates.equalTo;
import static org.apache.parquet.filter.ColumnRecordFilter.column;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnWriteStore;
import org.apache.parquet.column.ColumnWriter;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.impl.ColumnWriteStoreV1;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.mem.MemPageStore;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridValuesWriter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.GroupFactory;
import org.apache.parquet.example.data.GroupWriter;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ParameterizedClass(name = "useDictionary = {0}")
@ValueSource(booleans = {true, false})
public class TestColumnIO {

  @Parameter
  private boolean useDictionary;

  private static final Logger LOG = LoggerFactory.getLogger(TestColumnIO.class);

  private static final String oneOfEach = "message Document {\n"
      + "  required int64 a;\n"
      + "  required int32 b;\n"
      + "  required float c;\n"
      + "  required double d;\n"
      + "  required boolean e;\n"
      + "  required binary f;\n"
      + "  required int96 g;\n"
      + "  required fixed_len_byte_array(3) h;\n"
      + "}\n";

  private static final String schemaString = "message Document {\n"
      + "  required int64 DocId;\n"
      + "  optional group Links {\n"
      + "    repeated int64 Backward;\n"
      + "    repeated int64 Forward;\n"
      + "  }\n"
      + "  repeated group Name {\n"
      + "    repeated group Language {\n"
      + "      required binary Code;\n"
      + "      optional binary Country;\n"
      + "    }\n"
      + "    optional binary Url;\n"
      + "  }\n"
      + "}\n";

  int[][] expectedFSA = new int[][] {
    {1}, // 0: DocId
    {2, 1}, // 1: Links.Backward
    {3, 2}, // 2: Links.Forward
    {4, 4, 4}, // 3: Name.Language.Code
    {5, 5, 3}, // 4: Name.Language.Country
    {6, 3} // 5: Name.Url
  };

  int[][] expectedFSA2 = new int[][] {
    {1}, // 0: DocId
    {2, 1, 1}, // 1: Name.Language.Country
  };

  public static final String[] expectedEventsForR1 = {
    "startMessage()",
    "DocId.addLong(10)",
    "Links.start()",
    "Links.Forward.addLong(20)",
    "Links.Forward.addLong(40)",
    "Links.Forward.addLong(60)",
    "Links.end()",
    "Name.start()",
    "Name.Language.start()",
    "Name.Language.Code.addBinary(en-us)",
    "Name.Language.Country.addBinary(us)",
    "Name.Language.end()",
    "Name.Language.start()",
    "Name.Language.Code.addBinary(en)",
    "Name.Language.end()",
    "Name.Url.addBinary(http://A)",
    "Name.end()",
    "Name.start()",
    "Name.Url.addBinary(http://B)",
    "Name.end()",
    "Name.start()",
    "Name.Language.start()",
    "Name.Language.Code.addBinary(en-gb)",
    "Name.Language.Country.addBinary(gb)",
    "Name.Language.end()",
    "Name.end()",
    "endMessage()"
  };

  @Test
  public void testSchema() {
    assumeThat(useDictionary)
        .as("independent of useDictionary, so it only needs to run once")
        .isTrue();
    assertThat(schema).asString().isEqualTo(schemaString);
  }

  @Test
  public void testReadUsingRequestedSchemaWithExtraFields() {
    MessageType orginalSchema = new MessageType(
        "schema", new PrimitiveType(REQUIRED, INT32, "a"), new PrimitiveType(OPTIONAL, INT32, "b"));
    MessageType schemaWithExtraField = new MessageType(
        "schema",
        new PrimitiveType(OPTIONAL, INT32, "b"),
        new PrimitiveType(OPTIONAL, INT32, "a"),
        new PrimitiveType(OPTIONAL, INT32, "c"));
    MemPageStore memPageStoreForOriginalSchema = new MemPageStore(1);
    MemPageStore memPageStoreForSchemaWithExtraField = new MemPageStore(1);
    SimpleGroupFactory groupFactory = new SimpleGroupFactory(orginalSchema);
    writeGroups(
        orginalSchema,
        memPageStoreForOriginalSchema,
        useDictionary,
        groupFactory.newGroup().append("a", 1).append("b", 2));

    SimpleGroupFactory groupFactory2 = new SimpleGroupFactory(schemaWithExtraField);
    writeGroups(
        schemaWithExtraField,
        memPageStoreForSchemaWithExtraField,
        useDictionary,
        groupFactory2.newGroup().append("a", 1).append("b", 2).append("c", 3));

    {
      List<Group> groups = new ArrayList<>();
      groups.addAll(readGroups(memPageStoreForOriginalSchema, orginalSchema, schemaWithExtraField, 1));
      groups.addAll(
          readGroups(memPageStoreForSchemaWithExtraField, schemaWithExtraField, schemaWithExtraField, 1));
      // TODO: add once we have the support for empty projection
      //      groups1.addAll(readGroups(memPageStore3, schema3, schema2, 1));
      Object[][] expected = {
        {2, 1, null},
        {2, 1, 3},
        //          { null, null}
      };
      validateGroups(groups, expected);
    }
  }

  @Test
  public void testReadUsingRequestedSchemaWithIncompatibleField() {
    MessageType originalSchema = new MessageType("schema", new PrimitiveType(OPTIONAL, INT32, "e"));
    MemPageStore store = new MemPageStore(1);
    SimpleGroupFactory groupFactory = new SimpleGroupFactory(originalSchema);
    writeGroups(
        originalSchema, store, useDictionary, groupFactory.newGroup().append("e", 4));

    // Incompatible schema: different type
    MessageType schemaWithIncompatibleField = new MessageType("schema", new PrimitiveType(OPTIONAL, BINARY, "e"));
    assertThatThrownBy(() -> readGroups(store, originalSchema, schemaWithIncompatibleField, 1))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage(
            "The requested schema is not compatible with the file schema. incompatible types: optional binary e != optional int32 e");
  }

  @Test
  public void testReadUsingSchemaWithRequiredFieldThatWasOptional() {
    MessageType originalSchema = new MessageType("schema", new PrimitiveType(OPTIONAL, INT32, "e"));
    MemPageStore store = new MemPageStore(1);
    SimpleGroupFactory groupFactory = new SimpleGroupFactory(originalSchema);
    writeGroups(
        originalSchema, store, useDictionary, groupFactory.newGroup().append("e", 4));

    // Incompatible schema: required when it was optional
    MessageType schemaWithRequiredFieldThatWasOptional =
        new MessageType("schema", new PrimitiveType(REQUIRED, INT32, "e"));
    assertThatThrownBy(() -> readGroups(store, originalSchema, schemaWithRequiredFieldThatWasOptional, 1))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage(
            "The requested schema is not compatible with the file schema. incompatible types: required int32 e != optional int32 e");
  }

  private static final MessageType LIST_SCHEMA = MessageTypeParser.parseMessageType(
      "message schema { required group x (LIST) { repeated group list { required int32 element; } } }");

  /**
   * Like parquet-testing's bad_data/ARROW-GH-45185.parquet: 5 records, 10 values with the repetition levels
   * 1, 0, 1, 0, ..., so the first record starts with repetition level 1. The page is written directly, since
   * the column writers don't write such pages.
   */
  private static MemPageStore recordsStartingWithNonZeroRepetitionLevel() throws IOException {
    ColumnDescriptor column = LIST_SCHEMA.getColumns().get(0);
    RunLengthBitPackingHybridValuesWriter repetitionLevels =
        new RunLengthBitPackingHybridValuesWriter(1, 64, 64, new HeapByteBufferAllocator());
    RunLengthBitPackingHybridValuesWriter definitionLevels =
        new RunLengthBitPackingHybridValuesWriter(1, 64, 64, new HeapByteBufferAllocator());
    PlainValuesWriter values = new PlainValuesWriter(64, 64, new HeapByteBufferAllocator());
    for (int i = 0; i < 10; i++) {
      repetitionLevels.writeInteger(i % 2 == 0 ? 1 : 0);
      definitionLevels.writeInteger(1);
      values.writeInteger(i);
    }
    MemPageStore store = new MemPageStore(5);
    store.getPageWriter(column)
        .writePage(
            BytesInput.concat(repetitionLevels.getBytes(), definitionLevels.getBytes(), values.getBytes()),
            10,
            5,
            Statistics.createStats(column.getPrimitiveType()),
            Encoding.RLE,
            Encoding.RLE,
            Encoding.PLAIN);
    return store;
  }

  private static final String INVALID_RECORD_START_MESSAGE =
      "Invalid repetition level 1 at the start of a record in column [x, list, element]: "
          + "a record must start with repetition level 0";

  @Test
  public void testReadFailsOnRecordStartingWithNonZeroRepetitionLevel() throws IOException {
    MemPageStore store = recordsStartingWithNonZeroRepetitionLevel();
    assertThatThrownBy(() -> readGroups(store, LIST_SCHEMA, LIST_SCHEMA, 5))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage(INVALID_RECORD_START_MESSAGE);
  }

  @Test
  public void testFilteredReadFailsOnSkippedRecordStartingWithNonZeroRepetitionLevel() throws IOException {
    MemPageStore store = recordsStartingWithNonZeroRepetitionLevel();
    // No value matches, so FilteredRecordReader skips every record, starting with the invalid one.
    RecordReader<Group> recordReader = new ColumnIOFactory(true)
        .getColumnIO(LIST_SCHEMA)
        .getRecordReader(
            store,
            new GroupRecordConverter(LIST_SCHEMA),
            FilterCompat.get(column("x.list.element", equalTo(-1))));
    assertThat(recordReader).isInstanceOf(FilteredRecordReader.class);
    assertThatThrownBy(recordReader::read)
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage(INVALID_RECORD_START_MESSAGE);
  }

  @Test
  public void testReadUsingProjectedSchema() {
    MessageType orginalSchema = new MessageType(
        "schema", new PrimitiveType(REQUIRED, INT32, "a"), new PrimitiveType(REQUIRED, INT32, "b"));
    MessageType projectedSchema = new MessageType("schema", new PrimitiveType(OPTIONAL, INT32, "b"));
    MemPageStore store = new MemPageStore(1);
    SimpleGroupFactory groupFactory = new SimpleGroupFactory(orginalSchema);
    writeGroups(
        orginalSchema,
        store,
        useDictionary,
        groupFactory.newGroup().append("a", 1).append("b", 2));

    {
      List<Group> groups = new ArrayList<>();
      groups.addAll(readGroups(store, orginalSchema, projectedSchema, 1));
      Object[][] expected = {
        {2},
      };
      validateGroups(groups, expected);
    }
  }

  @Test
  public void testColumnIOAllowsProjectionWithinFileGroup() {
    GroupType fileGroup = Types.optionalGroup()
        .as(LogicalTypeAnnotation.fileType())
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("uri")
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("content_type")
        .named("file");
    GroupType projectedFileGroup = Types.optionalGroup()
        .as(LogicalTypeAnnotation.fileType())
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("content_type")
        .named("file");

    MessageColumnIO columnIO = new ColumnIOFactory()
        .getColumnIO(new MessageType("schema", projectedFileGroup), new MessageType("schema", fileGroup));

    assertThat(columnIO.getLeaves()).hasSize(1);

    MessageType fileSchema = new MessageType("schema", fileGroup);
    MessageType requestedSchema = new MessageType("schema", projectedFileGroup);
    Group record = new SimpleGroupFactory(fileSchema).newGroup();
    record.addGroup("file").append("uri", "s3://bucket/file").append("content_type", "image/png");
    MemPageStore pages = new MemPageStore(1);
    writeGroups(fileSchema, pages, useDictionary, record);

    List<Group> records = readGroups(pages, fileSchema, requestedSchema, 1);

    assertThat(records).hasSize(1);
    Group projected = records.get(0).getGroup("file", 0);
    assertThat(projected.getType()).isEqualTo(projectedFileGroup);
    assertThat(projected.getString("content_type", 0)).isEqualTo("image/png");
  }

  private void validateGroups(List<Group> groups1, Object[][] e1) {
    Iterator<Group> i1 = groups1.iterator();
    for (int i = 0; i < e1.length; i++) {
      Object[] objects = e1[i];
      Group next = i1.next();
      for (int j = 0; j < objects.length; j++) {
        Object object = objects[j];
        if (object == null) {
          assertThat(next.getFieldRepetitionCount(j)).isEqualTo(0);
        } else {
          assertThat(next.getFieldRepetitionCount(j)).isEqualTo(1);
          assertThat(next.getInteger(j, 0)).isEqualTo(object);
        }
      }
    }
  }

  private List<Group> readGroups(
      MemPageStore memPageStore, MessageType fileSchema, MessageType requestedSchema, int n) {
    ColumnIOFactory columnIOFactory = new ColumnIOFactory(true);
    MessageColumnIO columnIO = columnIOFactory.getColumnIO(requestedSchema, fileSchema);
    RecordReaderImplementation<Group> recordReader = getRecordReader(columnIO, requestedSchema, memPageStore);
    List<Group> groups = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      groups.add(recordReader.read());
    }
    return groups;
  }

  private void writeGroups(
      MessageType writtenSchema, MemPageStore memPageStore, boolean useDictionary, Group... groups) {
    ColumnIOFactory columnIOFactory = new ColumnIOFactory(true);
    ColumnWriteStoreV1 columns = newColumnWriteStore(memPageStore, useDictionary);
    MessageColumnIO columnIO = columnIOFactory.getColumnIO(writtenSchema);
    RecordConsumer recordWriter = columnIO.getRecordWriter(columns);
    GroupWriter groupWriter = new GroupWriter(recordWriter, writtenSchema);
    for (Group group : groups) {
      groupWriter.write(group);
    }
    recordWriter.flush();
    columns.flush();
  }

  @Test
  public void testColumnIO() {
    log(schema);
    log("r1");
    log(r1);
    log("r2");
    log(r2);

    MemPageStore memPageStore = new MemPageStore(2);
    ColumnWriteStoreV1 columns = newColumnWriteStore(memPageStore, useDictionary);

    ColumnIOFactory columnIOFactory = new ColumnIOFactory(true);
    {
      MessageColumnIO columnIO = columnIOFactory.getColumnIO(schema);
      log(columnIO);
      RecordConsumer recordWriter = columnIO.getRecordWriter(columns);
      GroupWriter groupWriter = new GroupWriter(recordWriter, schema);
      groupWriter.write(r1);
      groupWriter.write(r2);

      recordWriter.flush();
      columns.flush();
      log(columns);
      log("=========");

      RecordReaderImplementation<Group> recordReader = getRecordReader(columnIO, schema, memPageStore);

      validateFSA(expectedFSA, columnIO, recordReader);

      List<Group> records = new ArrayList<>();
      records.add(recordReader.read());
      records.add(recordReader.read());

      int i = 0;
      for (Group record : records) {
        log("r" + (++i));
        log(record);
      }
      assertThat(records.get(0))
          .as("deserialization does not display the same result")
          .asString()
          .isEqualTo(r1.toString());
      assertThat(records.get(1))
          .as("deserialization does not display the same result")
          .asString()
          .isEqualTo(r2.toString());
    }
    {
      MessageColumnIO columnIO2 = columnIOFactory.getColumnIO(schema2);

      List<Group> records = new ArrayList<>();
      RecordReaderImplementation<Group> recordReader = getRecordReader(columnIO2, schema2, memPageStore);

      validateFSA(expectedFSA2, columnIO2, recordReader);

      records.add(recordReader.read());
      records.add(recordReader.read());

      int i = 0;
      for (Group record : records) {
        log("r" + (++i));
        log(record);
      }
      assertThat(records.get(0))
          .as("deserialization does not display the expected result")
          .asString()
          .isEqualTo(pr1.toString());
      assertThat(records.get(1))
          .as("deserialization does not display the expected result")
          .asString()
          .isEqualTo(pr2.toString());
    }
  }

  @Test
  public void testOneOfEach() {
    MessageType oneOfEachSchema = MessageTypeParser.parseMessageType(oneOfEach);
    GroupFactory gf = new SimpleGroupFactory(oneOfEachSchema);
    Group g1 = gf.newGroup()
        .append("a", 1l)
        .append("b", 2)
        .append("c", 3.0f)
        .append("d", 4.0d)
        .append("e", true)
        .append("f", Binary.fromString("6"))
        .append("g", new NanoTime(1234, System.currentTimeMillis() * 1000))
        .append("h", Binary.fromString("abc"));

    testSchema(oneOfEachSchema, List.of(g1), useDictionary);
  }

  @Test
  public void testRequiredOfRequired() {
    MessageType reqreqSchema = MessageTypeParser.parseMessageType(
        "message Document {\n" + "  required group foo {\n" + "    required int64 bar;\n" + "  }\n" + "}\n");

    GroupFactory gf = new SimpleGroupFactory(reqreqSchema);
    Group g1 = gf.newGroup();
    g1.addGroup("foo").append("bar", 2l);

    testSchema(reqreqSchema, List.of(g1), useDictionary);
  }

  @Test
  public void testOptionalRequiredInteraction() {
    for (int i = 0; i < 6; i++) {
      Type current = new PrimitiveType(Repetition.REQUIRED, PrimitiveTypeName.BINARY, "primitive");
      for (int j = 0; j < i; j++) {
        current = new GroupType(Repetition.REQUIRED, "req" + j, current);
      }
      MessageType groupSchema = new MessageType("schema" + i, current);
      GroupFactory gf = new SimpleGroupFactory(groupSchema);
      List<Group> groups = new ArrayList<>();
      Group root = gf.newGroup();
      Group currentGroup = root;
      for (int j = 0; j < i; j++) {
        currentGroup = currentGroup.addGroup(0);
      }
      currentGroup.add(0, Binary.fromString("foo"));
      groups.add(root);
      testSchema(groupSchema, groups, useDictionary);
    }
    for (int i = 0; i < 6; i++) {
      Type current = new PrimitiveType(Repetition.OPTIONAL, PrimitiveTypeName.BINARY, "primitive");
      for (int j = 0; j < i; j++) {
        current = new GroupType(Repetition.REQUIRED, "req" + j, current);
      }
      MessageType groupSchema = new MessageType("schema" + (i + 6), current);
      GroupFactory gf = new SimpleGroupFactory(groupSchema);
      List<Group> groups = new ArrayList<>();
      Group rootDefined = gf.newGroup();
      Group rootUndefined = gf.newGroup();
      Group currentDefinedGroup = rootDefined;
      Group currentUndefinedGroup = rootUndefined;
      for (int j = 0; j < i; j++) {
        currentDefinedGroup = currentDefinedGroup.addGroup(0);
        currentUndefinedGroup = currentUndefinedGroup.addGroup(0);
      }
      currentDefinedGroup.add(0, Binary.fromString("foo"));
      groups.add(rootDefined);
      groups.add(rootUndefined);
      testSchema(groupSchema, groups, useDictionary);
    }
    for (int i = 0; i < 6; i++) {
      Type current = new PrimitiveType(Repetition.OPTIONAL, PrimitiveTypeName.BINARY, "primitive");
      for (int j = 0; j < 6; j++) {
        current = new GroupType(i == j ? Repetition.OPTIONAL : Repetition.REQUIRED, "req" + j, current);
      }
      MessageType groupSchema = new MessageType("schema" + (i + 12), current);
      GroupFactory gf = new SimpleGroupFactory(groupSchema);
      List<Group> groups = new ArrayList<>();
      Group rootDefined = gf.newGroup();
      Group rootUndefined = gf.newGroup();
      Group currentDefinedGroup = rootDefined;
      Group currentUndefinedGroup = rootUndefined;
      for (int j = 0; j < 6; j++) {
        currentDefinedGroup = currentDefinedGroup.addGroup(0);
        if (i < j) {
          currentUndefinedGroup = currentUndefinedGroup.addGroup(0);
        }
      }
      currentDefinedGroup.add(0, Binary.fromString("foo"));
      groups.add(rootDefined);
      groups.add(rootUndefined);
      testSchema(groupSchema, groups, useDictionary);
    }
  }

  private void testSchema(MessageType messageSchema, List<Group> groups, boolean useDictionary) {
    MemPageStore memPageStore = new MemPageStore(groups.size());
    ColumnWriteStoreV1 columns = newColumnWriteStore(memPageStore, useDictionary);

    ColumnIOFactory columnIOFactory = new ColumnIOFactory(true);
    MessageColumnIO columnIO = columnIOFactory.getColumnIO(messageSchema);
    log(columnIO);

    // Write groups.
    RecordConsumer recordWriter = columnIO.getRecordWriter(columns);
    GroupWriter groupWriter = new GroupWriter(recordWriter, messageSchema);
    for (Group group : groups) {
      groupWriter.write(group);
    }
    recordWriter.flush();
    columns.flush();

    // Read groups and verify.
    RecordReaderImplementation<Group> recordReader = getRecordReader(columnIO, messageSchema, memPageStore);
    for (Group group : groups) {
      final Group got = recordReader.read();
      assertThat(got)
          .as("deserialization does not display the same result")
          .asString()
          .isEqualTo(group.toString());
    }
  }

  private RecordReaderImplementation<Group> getRecordReader(
      MessageColumnIO columnIO, MessageType schema, PageReadStore pageReadStore) {
    RecordMaterializer<Group> recordConverter = new GroupRecordConverter(schema);

    return (RecordReaderImplementation<Group>) columnIO.getRecordReader(pageReadStore, recordConverter);
  }

  private void log(Object o) {
    LOG.info("{}", o);
  }

  private void validateFSA(
      int[][] expectedFSA, MessageColumnIO columnIO, RecordReaderImplementation<?> recordReader) {
    log("FSA: ----");
    List<PrimitiveColumnIO> leaves = columnIO.getLeaves();
    for (int i = 0; i < leaves.size(); ++i) {
      PrimitiveColumnIO primitiveColumnIO = leaves.get(i);
      log(Arrays.toString(primitiveColumnIO.getFieldPath()));
      for (int r = 0; r < expectedFSA[i].length; r++) {
        int next = expectedFSA[i][r];
        log(" " + r + " -> "
            + (next == leaves.size()
                ? "end"
                : Arrays.toString(leaves.get(next).getFieldPath())) + ": "
            + recordReader.getNextLevel(i, r));
        assertThat(recordReader.getNextReader(i, r)).isEqualTo(next);
      }
    }
    log("----");
  }

  @Test
  public void testPushParser() {
    MemPageStore memPageStore = new MemPageStore(1);
    ColumnWriteStoreV1 columns = newColumnWriteStore(memPageStore, useDictionary);
    MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(schema);
    RecordConsumer recordWriter = columnIO.getRecordWriter(columns);
    new GroupWriter(recordWriter, schema).write(r1);
    recordWriter.flush();
    columns.flush();

    RecordReader<Void> recordReader =
        columnIO.getRecordReader(memPageStore, new ExpectationValidatingConverter(expectedEventsForR1, schema));
    recordReader.read();
  }

  private ColumnWriteStoreV1 newColumnWriteStore(MemPageStore memPageStore, boolean useDictionary) {
    return new ColumnWriteStoreV1(
        memPageStore,
        ParquetProperties.builder()
            .withPageSize(800)
            .withDictionaryPageSize(800)
            .withDictionaryEncoding(useDictionary)
            .build());
  }

  @Test
  public void testEmptyField() {
    MemPageStore memPageStore = new MemPageStore(1);
    ColumnWriteStoreV1 columns = newColumnWriteStore(memPageStore, useDictionary);
    MessageColumnIO columnIO = new ColumnIOFactory(true).getColumnIO(schema);
    final RecordConsumer recordWriter = columnIO.getRecordWriter(columns);
    recordWriter.startMessage();
    recordWriter.startField("DocId", 0);
    recordWriter.addLong(0);
    recordWriter.endField("DocId", 0);
    recordWriter.startField("Links", 1);
    assertThatThrownBy(() -> recordWriter.endField("Links", 1))
        .isInstanceOf(ParquetEncodingException.class)
        .hasMessage("empty fields are illegal, the field should be ommited completely instead");
  }

  @Test
  public void testGroupWriter() {
    assumeThat(useDictionary)
        .as("independent of useDictionary, so it only needs to run once")
        .isTrue();
    List<Group> result = new ArrayList<>();
    final GroupRecordConverter groupRecordConverter = new GroupRecordConverter(schema);
    RecordConsumer groupConsumer = new ConverterConsumer(groupRecordConverter.getRootConverter(), schema);
    GroupWriter groupWriter = new GroupWriter(new RecordConsumerLoggingWrapper(groupConsumer), schema);
    groupWriter.write(r1);
    result.add(groupRecordConverter.getCurrentRecord());
    groupWriter.write(r2);
    result.add(groupRecordConverter.getCurrentRecord());
    assertThat(r1)
        .as("deserialization does not display the expected result")
        .asString()
        .isEqualTo(result.get(0).toString());
    assertThat(r2)
        .as("deserialization does not display the expected result")
        .asString()
        .isEqualTo(result.get(1).toString());
  }

  @Test
  public void testWriteWithGroupWriter() {
    assumeThat(useDictionary)
        .as("independent of useDictionary, so it only needs to run once")
        .isTrue();

    final String[] expected = {
      "[DocId]: 10, r:0, d:0",
      "[Links, Forward]: 20, r:0, d:2",
      "[Links, Forward]: 40, r:1, d:2",
      "[Links, Forward]: 60, r:1, d:2",
      "[Links, Backward]: null, r:0, d:1",
      "[Name, Language, Code]: en-us, r:0, d:2",
      "[Name, Language, Country]: us, r:0, d:3",
      "[Name, Language, Code]: en, r:2, d:2",
      "[Name, Language, Country]: null, r:2, d:2",
      "[Name, Url]: http://A, r:0, d:2",
      "[Name, Url]: http://B, r:1, d:2",
      "[Name, Language, Code]: null, r:1, d:1",
      "[Name, Language, Country]: null, r:1, d:1",
      "[Name, Language, Code]: en-gb, r:1, d:2",
      "[Name, Language, Country]: gb, r:1, d:3",
      "[Name, Url]: null, r:1, d:1",
      "[DocId]: 20, r:0, d:0",
      "[Links, Backward]: 10, r:0, d:2",
      "[Links, Backward]: 30, r:1, d:2",
      "[Links, Forward]: 80, r:0, d:2",
      "[Name, Url]: http://C, r:0, d:2",
      "[Name, Language, Code]: null, r:0, d:1",
      "[Name, Language, Country]: null, r:0, d:1"
    };

    ValidatingColumnWriteStore columns = new ValidatingColumnWriteStore(expected);
    MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(schema);
    RecordConsumer recordWriter = columnIO.getRecordWriter(columns);
    GroupWriter groupWriter = new GroupWriter(recordWriter, schema);
    groupWriter.write(r1);
    groupWriter.write(r2);
    recordWriter.flush();
    columns.validate();
    columns.flush();
    columns.close();
  }
}

final class ValidatingColumnWriteStore implements ColumnWriteStore {
  private final String[] expected;
  int counter = 0;

  ValidatingColumnWriteStore(String[] expected) {
    this.expected = expected;
  }

  @Override
  public void close() {}

  @Override
  public ColumnWriter getColumnWriter(final ColumnDescriptor path) {
    return new ColumnWriter() {
      private void validate(Object value, int repetitionLevel, int definitionLevel) {
        String actual = Arrays.toString(path.getPath()) + ": " + value + ", r:" + repetitionLevel + ", d:"
            + definitionLevel;
        assertThat(actual).isEqualTo(expected[counter]);
        ++counter;
      }

      @Override
      public void writeNull(int repetitionLevel, int definitionLevel) {
        validate(null, repetitionLevel, definitionLevel);
      }

      @Override
      public void write(Binary value, int repetitionLevel, int definitionLevel) {
        validate(value.toStringUsingUTF8(), repetitionLevel, definitionLevel);
      }

      @Override
      public void write(float value, int repetitionLevel, int definitionLevel) {
        validate(value, repetitionLevel, definitionLevel);
      }

      @Override
      public void write(boolean value, int repetitionLevel, int definitionLevel) {
        validate(value, repetitionLevel, definitionLevel);
      }

      @Override
      public void write(int value, int repetitionLevel, int definitionLevel) {
        validate(value, repetitionLevel, definitionLevel);
      }

      @Override
      public void write(long value, int repetitionLevel, int definitionLevel) {
        validate(value, repetitionLevel, definitionLevel);
      }

      @Override
      public void close() {}

      @Override
      public long getBufferedSizeInMemory() {
        throw new UnsupportedOperationException();
      }

      @Override
      public void write(double value, int repetitionLevel, int definitionLevel) {
        validate(value, repetitionLevel, definitionLevel);
      }
    };
  }

  public void validate() {
    assertThat(counter).as("read all events").isEqualTo(expected.length);
  }

  @Override
  public void endRecord() {}

  @Override
  public void flush() {}

  @Override
  public long getAllocatedSize() {
    return 0;
  }

  @Override
  public long getBufferedSize() {
    return 0;
  }

  @Override
  public String memUsageString() {
    return null;
  }
}
