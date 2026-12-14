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

import static org.apache.parquet.filter.ColumnPredicates.equalTo;
import static org.apache.parquet.filter2.predicate.FilterApi.contains;
import static org.apache.parquet.filter2.predicate.FilterApi.eq;
import static org.apache.parquet.filter2.predicate.FilterApi.intColumn;
import static org.apache.parquet.filter2.predicate.FilterApi.or;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.filter2.columnindex.RowRanges;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.format.ConvertedType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.InvalidSchemaException;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class TestVectorReadWrite {
  @TempDir
  private java.nio.file.Path tempDir;

  private static MessageType schema(String outer, int length, boolean nested) {
    String vector =
        outer + " group v (FINITE_VECTOR(" + length + ")) { repeated group list { required float element; } }";
    return MessageTypeParser.parseMessageType(
        nested ? "message m { repeated group outer { " + vector + " } }" : "message m { " + vector + " }");
  }

  private Path writeVectors(MessageType schema, WriterVersion version, boolean dictionary, List<Group> rows)
      throws IOException {
    Path path = new Path(tempDir.resolve(UUID.randomUUID() + ".parquet").toUri());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withWriterVersion(version)
        .withDictionaryEncoding(dictionary)
        .withPageRowCountLimit(2)
        .withMinRowCountForPageSizeCheck(1)
        .withMaxRowCountForPageSizeCheck(1)
        .build()) {
      for (Group row : rows) writer.write(row);
    }
    return path;
  }

  private static MessageType mixedSchema() {
    return MessageTypeParser.parseMessageType("message m {"
        + " required group vector_float (FINITE_VECTOR(5)) { repeated group list {"
        + " required float element; } }"
        + " required group vector_double (FINITE_VECTOR(3)) { repeated group list {"
        + " required double element; } }"
        + " required group vector_flba (FINITE_VECTOR(2)) { repeated group list {"
        + " required fixed_len_byte_array(2) element (FLOAT16); } }"
        + " required group vector_i64 (FINITE_VECTOR(2)) { repeated group list {"
        + " required int64 element; } }"
        + " required group vector_i32 (FINITE_VECTOR(1)) { repeated group list {"
        + " required int32 element; } }"
        + " required group vector_short (FINITE_VECTOR(1)) { repeated group list {"
        + " required int32 element (INTEGER(16,true)); } }"
        + " required group vector_unsigned_long (FINITE_VECTOR(1)) { repeated group list {"
        + " required int64 element (INTEGER(64,false)); } }"
        + " required group vector_int_decimal (FINITE_VECTOR(1)) { repeated group list {"
        + " required int32 element (DECIMAL(9,2)); } }"
        + " required group vector_flba_decimal (FINITE_VECTOR(1)) { repeated group list {"
        + " required fixed_len_byte_array(4) element (DECIMAL(9,2)); } }"
        + " required group vector_decimal64 (FINITE_VECTOR(1)) { repeated group list {"
        + " required int64 element (DECIMAL(18,2)); } }"
        + " required group vector_boolean (FINITE_VECTOR(2)) { repeated group list {"
        + " required boolean element; } }"
        + " optional group vector_nested { required group vec (FINITE_VECTOR(2)) {"
        + " repeated group list { required int32 element; } } }"
        + " optional group vector_nullable (FINITE_VECTOR(2)) { repeated group list {"
        + " required int32 element; } }"
        + " required group vector_list (LIST) { repeated group list {"
        + " optional group element (FINITE_VECTOR(2)) { repeated group list {"
        + " required int32 element; } } } } }");
  }

  private static List<Group> mixedRows() {
    List<Group> rows = new ArrayList<>();
    SimpleGroupFactory factory = new SimpleGroupFactory(mixedSchema());
    int[][][] lists = {{}, {null}, {{1, 2}}, {{3, 4}, {5, 6}}, {null, {7, 8}}, {{9, 10}, null, {11, 12}}};
    for (int i = 0; i < 6; i++) {
      Group row = factory.newGroup();
      Group vector = row.addGroup("vector_float");
      for (float value : new float[] {i + 0.5f, -0.0f, Float.MIN_VALUE, -0.25f, 100.0f}) {
        vector.addGroup("list").append("element", value);
      }
      Group doubles = row.addGroup("vector_double");
      for (double value : new double[] {i + 0.25d, -0.0d, Double.MIN_VALUE}) {
        doubles.addGroup("list").append("element", value);
      }
      Group half = row.addGroup("vector_flba");
      half.addGroup("list").append("element", Binary.fromConstantByteArray(new byte[] {0, (byte) 0x80}));
      half.addGroup("list").append("element", Binary.fromConstantByteArray(new byte[] {1, 0}));
      Group longs = row.addGroup("vector_i64");
      longs.addGroup("list").append("element", 9L);
      longs.addGroup("list").append("element", 10L);
      row.addGroup("vector_i32").addGroup("list").append("element", i);
      row.addGroup("vector_short").addGroup("list").append("element", -7);
      row.addGroup("vector_unsigned_long").addGroup("list").append("element", -1L);
      row.addGroup("vector_int_decimal").addGroup("list").append("element", 125);
      row.addGroup("vector_flba_decimal")
          .addGroup("list")
          .append("element", Binary.fromConstantByteArray(new byte[] {0, 0, 0x7c, 0}));
      row.addGroup("vector_decimal64").addGroup("list").append("element", 123456789012345678L);
      Group bool = row.addGroup("vector_boolean");
      bool.addGroup("list").append("element", true);
      bool.addGroup("list").append("element", false);
      if (i != 1 && i != 4) {
        Group nested = row.addGroup("vector_nested").addGroup("vec");
        nested.addGroup("list").append("element", 7);
        nested.addGroup("list").append("element", 8);
      }
      if (i >= 2) {
        Group nullable = row.addGroup("vector_nullable");
        nullable.addGroup("list").append("element", 7);
        nullable.addGroup("list").append("element", 8);
      }
      Group list = row.addGroup("vector_list");
      for (int[] values : lists[i]) {
        Group entry = list.addGroup("list");
        if (values != null) {
          Group element = entry.addGroup("element");
          for (int value : values) element.addGroup("list").append("element", value);
        }
      }
      rows.add(row);
    }
    return rows;
  }

  private static FileMetaData readFooter(Path path) throws IOException {
    byte[] bytes = Files.readAllBytes(java.nio.file.Path.of(path.toUri()));
    int length = BytesUtils.readIntLittleEndian(bytes, bytes.length - 8);
    return Util.readFileMetaData(new ByteArrayInputStream(bytes, bytes.length - 8 - length, length));
  }

  private static void rewriteFooter(Path path, Consumer<FileMetaData> edit) throws IOException {
    java.nio.file.Path local = java.nio.file.Path.of(path.toUri());
    byte[] original = Files.readAllBytes(local);
    int footerLength = BytesUtils.readIntLittleEndian(original, original.length - 8);
    FileMetaData footer = readFooter(path);
    edit.accept(footer);
    ByteArrayOutputStream encoded = new ByteArrayOutputStream();
    Util.writeFileMetaData(footer, encoded);
    ByteArrayOutputStream rewritten = new ByteArrayOutputStream();
    rewritten.write(original, 0, original.length - 8 - footerLength);
    encoded.writeTo(rewritten);
    BytesUtils.writeIntLittleEndian(rewritten, encoded.size());
    rewritten.write(original, original.length - 4, 4);
    Files.write(local, rewritten.toByteArray());
  }

  private static Path referenceFile(String name) throws IOException {
    Path path = new InterOpTester().GetInterOpFile(name, "dd09f3582a7aa86ad6cc6d8445972c845b7b9698");
    return new Path(java.nio.file.Path.of(path.toString()).toUri());
  }

  private static List<Group> listRows(MessageType schema, int... lengths) {
    List<Group> rows = new ArrayList<>();
    int value = 0;
    for (int length : lengths) {
      Group row = new SimpleGroupFactory(schema).newGroup();
      if (length >= 0) {
        Group parent = schema.containsField("outer") ? row.addGroup("outer") : row;
        Group vector = parent.addGroup("v");
        for (int i = 0; i < length; i++) {
          vector.addGroup("list").append("element", (float) value++);
        }
      }
      rows.add(row);
    }
    return rows;
  }

  private static List<Group> readGroups(Path path, MessageType requested) throws IOException {
    try (ParquetFileReader reader =
        ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())))) {
      reader.setRequestedSchema(requested);
      try (PageReadStore pages = reader.readRowGroup(0)) {
        MessageType fileSchema = reader.getFileMetaData().getSchema();
        MessageColumnIO columns = new ColumnIOFactory().getColumnIO(requested, fileSchema);
        RecordReader<Group> records = columns.getRecordReader(pages, new GroupRecordConverter(requested));
        List<Group> result = new ArrayList<>();
        for (long i = 0; i < pages.getRowCount(); i++) result.add(records.read());
        return result;
      }
    }
  }

  private static void assertVectorRows(List<Group> actual, int... lengths) {
    assertThat(actual).hasSize(lengths.length);
    int value = 0;
    for (int row = 0; row < lengths.length; row++) {
      Group vector = actual.get(row).getGroup("v", 0);
      assertThat(vector.getFieldRepetitionCount("list")).isEqualTo(lengths[row]);
      for (int i = 0; i < lengths[row]; i++) {
        assertThat(vector.getGroup("list", i).getFloat("element", 0)).isEqualTo((float) value++);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"PARQUET_1_0,false", "PARQUET_1_0,true", "PARQUET_2_0,false", "PARQUET_2_0,true"})
  public void testVectorRoundTrip(WriterVersion version, boolean dictionary) throws IOException {
    Path path = writeVectors(mixedSchema(), version, dictionary, mixedRows());
    verifyMixedFile(path, version, dictionary);
    if (!dictionary) verifyFilteredRows(path);
    if (version == WriterVersion.PARQUET_1_0 && !dictionary) {
      Path legacy = new Path(tempDir.resolve("legacy-list.parquet").toUri());
      Files.copy(java.nio.file.Path.of(path.toUri()), java.nio.file.Path.of(legacy.toUri()));
      rewriteFooter(
          legacy,
          footer -> footer.getSchema().stream()
              .filter(element -> element.isSetLogicalType()
                  && element.getLogicalType().isSetFINITE_VECTOR())
              .forEach(org.apache.parquet.format.SchemaElement::unsetLogicalType));
      List<org.apache.parquet.format.SchemaElement> vectors = readFooter(legacy).getSchema().stream()
          .filter(element -> element.getConverted_type() == org.apache.parquet.format.ConvertedType.LIST)
          .toList();
      assertThat(vectors).hasSize(15);
      try (ParquetReader<Group> reader =
          ParquetReader.builder(new GroupReadSupport(), legacy).build()) {
        for (Group expected : mixedRows()) assertRow(reader.read(), expected);
        assertThat(reader.read()).isNull();
      }
    }
  }

  private static void assertRow(Group actual, Group expected) {
    assertThat(actual).isNotNull();
    assertThat(actual.getType().getFieldCount())
        .isEqualTo(expected.getType().getFieldCount());
    for (int field = 0; field < expected.getType().getFieldCount(); field++) {
      assertThat(actual.getType().getFieldName(field))
          .isEqualTo(expected.getType().getFieldName(field));
      assertThat(actual.getFieldRepetitionCount(field)).isEqualTo(expected.getFieldRepetitionCount(field));
      for (int index = 0; index < expected.getFieldRepetitionCount(field); index++) {
        if (!expected.getType().getType(field).isPrimitive()) {
          assertRow(actual.getGroup(field, index), expected.getGroup(field, index));
        } else {
          assertThat(((SimpleGroup) actual).getObject(field, index))
              .isEqualTo(((SimpleGroup) expected).getObject(field, index));
        }
      }
    }
  }

  private static void verifyMixedFile(Path path, WriterVersion version, boolean dictionary) throws IOException {
    MessageType schema = mixedSchema();
    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), path).build()) {
      for (Group expected : mixedRows()) assertRow(reader.read(), expected);
      assertThat(reader.read()).isNull();
    }
    try (ParquetFileReader reader =
        ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())))) {
      assertThat(reader.getFooter().getFileMetaData().getSchema()).isEqualTo(schema);
      assertThat(reader.getFooter().getBlocks()).hasSize(1);
      assertThat(reader.getFooter().getBlocks().get(0).getRowCount()).isEqualTo(6);
      try (PageReadStore pages = reader.readRowGroup(0)) {
        PageReader f = pages.getPageReader(schema.getColumns().get(0));
        if (dictionary) {
          assertThat(f.readDictionaryPage()).isNotNull();
        } else {
          assertThat(f.readDictionaryPage()).isNull();
        }
        DataPage page = f.readPage();
        assertThat(page)
            .isInstanceOf(version == WriterVersion.PARQUET_1_0 ? DataPageV1.class : DataPageV2.class);
      }
    }
    List<org.apache.parquet.format.SchemaElement> vectors = readFooter(path).getSchema().stream()
        .filter(element ->
            element.isSetLogicalType() && element.getLogicalType().isSetFINITE_VECTOR())
        .toList();
    assertThat(vectors)
        .hasSize(14)
        .extracting(element -> element.getConverted_type())
        .containsOnly(ConvertedType.LIST);
    assertThat((int) vectors.get(0).getLogicalType().getSetField().getThriftFieldId())
        .isEqualTo(20);
  }

  private static void verifyFilteredRows(Path path) throws IOException {
    MessageType schema = mixedSchema();
    List<Group> expected = mixedRows();
    var column = intColumn("vector_i32.list.element");
    var predicate = or(contains(eq(column, 2)), contains(eq(column, 3)));
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
        .withFilter(FilterCompat.get(predicate))
        .useColumnIndexFilter(true)
        .build()) {
      assertRow(reader.read(), expected.get(2));
      assertRow(reader.read(), expected.get(3));
      assertThat(reader.read()).isNull();
    }
    try (ParquetFileReader reader =
            ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())));
        PageReadStore pages = reader.readFilteredRowGroup(
            0, RowRanges.builder().addSelectedRange(1, 4).build())) {
      assertThat(pages.getRowIndexes()).isPresent();
      MessageColumnIO columns = new ColumnIOFactory().getColumnIO(schema, schema);
      RecordReader<Group> records = columns.getRecordReader(pages, new GroupRecordConverter(schema));
      for (int i = 1; i <= 4; i++) assertRow(records.read(), expected.get(i));
    }
    try (ParquetFileReader reader =
            ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())));
        PageReadStore pages = reader.readRowGroup(0)) {
      MessageColumnIO columns = new ColumnIOFactory().getColumnIO(schema, schema);
      RecordReader<Group> records = columns.getRecordReader(
          pages,
          new GroupRecordConverter(schema),
          FilterCompat.get(org.apache.parquet.filter.ColumnRecordFilter.column(
              "vector_i32.list.element", equalTo(3))));
      assertRow(records.read(), expected.get(3));
      assertThat(records.read()).isNull();
    }
  }

  @Test
  public void testInvalidVectorWriteSchema() {
    GroupType vector = schema("required", 2, false).getType("v").asGroupType();
    GroupType invalid = vector.withNewFields(
        Types.repeatedGroup().optional(FLOAT).named("element").named("list"));
    MessageType schema = Types.buildMessage()
        .optionalGroup()
        .addField(invalid)
        .named("parent")
        .named("m");
    assertThatThrownBy(() -> writeVectors(schema, WriterVersion.PARQUET_1_0, false, List.of()))
        .isInstanceOf(InvalidSchemaException.class)
        .hasMessage("Invalid FINITE_VECTOR schema: " + invalid);
  }

  @Test
  public void testVectorReadProjection() throws Exception {
    MessageType list = MessageTypeParser.parseMessageType(
        schema("required", 5, false).toString().replace("FINITE_VECTOR(5)", "LIST"));
    MessageType vector = schema("required", 5, false);
    Path path = writeVectors(list, WriterVersion.PARQUET_1_0, false, listRows(list, 4, 6));
    assertVectorRows(readGroups(path, vector), 4, 6);

    Path vectorPath = writeVectors(vector, WriterVersion.PARQUET_1_0, false, listRows(vector, 5, 5));
    for (MessageType requested : List.of(vector, list)) {
      assertVectorRows(readGroups(vectorPath, requested), 5, 5);
    }
  }

  @ParameterizedTest
  @CsvSource({"false", "true"})
  public void testVectorValuesAreNotValidated(boolean validation) throws IOException {
    MessageType schema = schema("required", 3, false);
    Group row = new SimpleGroupFactory(schema).newGroup();
    Group vector = row.addGroup("v");
    for (float value : new float[] {Float.NaN, Float.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY}) {
      vector.addGroup("list").append("element", value);
    }
    Path path = new Path(tempDir.resolve("non-finite.parquet").toUri());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(path)
        .withType(schema)
        .withValidation(validation)
        .build()) {
      writer.write(row);
    }
    assertRow(readGroups(path, schema).get(0), row);
  }

  @ParameterizedTest
  @CsvSource({"finite_vector_v1.parquet,PARQUET_1_0", "finite_vector_v2.parquet,PARQUET_2_0"})
  public void testVectorReferenceFile(String name, WriterVersion version) throws Exception {
    Path path = referenceFile(name);
    verifyMixedFile(path, version, false);
    Set<Encoding> encodings = EnumSet.noneOf(Encoding.class);
    try (ParquetFileReader reader =
            ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())));
        PageReadStore pages = reader.readRowGroup(0)) {
      var stats =
          reader.getFooter().getBlocks().get(0).getColumns().get(0).getSizeStatistics();
      assertThat(stats.getRepetitionLevelHistogram()).containsExactly(6L, 24L);
      for (var column : mixedSchema().getColumns()) {
        PageReader pageReader = pages.getPageReader(column);
        DataPage page;
        while ((page = pageReader.readPage()) != null) {
          encodings.add(
              page instanceof DataPageV1
                  ? ((DataPageV1) page).getValueEncoding()
                  : ((DataPageV2) page).getDataEncoding());
        }
      }
    }
    assertThat(encodings)
        .contains(
            Encoding.PLAIN,
            version == WriterVersion.PARQUET_1_0 ? Encoding.PLAIN_DICTIONARY : Encoding.RLE_DICTIONARY);
    if (version == WriterVersion.PARQUET_2_0) {
      assertThat(encodings).contains(Encoding.DELTA_BINARY_PACKED);
    }
  }

  @Test
  public void testSplitVectorFile() throws Exception {
    Path path = referenceFile("finite_vector_v1.parquet");
    MessageType schema = mixedSchema();
    try (ParquetFileReader reader =
            ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())));
        PageReadStore pages = reader.readRowGroup(0)) {
      PageReader column = pages.getPageReader(schema.getColumns().get(0));
      for (int count : new int[] {3, 4, 23}) {
        DataPageV1 page = (DataPageV1) column.readPage();
        assertThat(page.getValueCount()).isEqualTo(count);
      }
      assertThat(column.readPage()).isNull();
    }
    Path invalid = new Path(tempDir.resolve("split-invalid.parquet").toUri());
    Files.copy(java.nio.file.Path.of(path.toUri()), java.nio.file.Path.of(invalid.toUri()));
    rewriteFooter(
        invalid,
        footer -> footer.getSchema()
            .get(1)
            .getLogicalType()
            .getFINITE_VECTOR()
            .setNum_elements(6));
    assertThatThrownBy(() -> readGroups(invalid, schema))
        .isInstanceOf(ParquetDecodingException.class)
        .hasMessage(
            "Invalid FINITE_VECTOR length for [vector_float, list, element]: expected 6 elements, got 5");
  }

  @ParameterizedTest
  @CsvSource({
    "PARQUET_1_0,required,false,5,4",
    "PARQUET_2_0,required,false,4,6",
    "PARQUET_1_0,required,false,6,4",
    "PARQUET_2_0,required,false,0,10",
    "PARQUET_2_0,optional,false,-1,4",
    "PARQUET_1_0,optional,false,-1,0",
    "PARQUET_2_0,required,true,4,6",
    "PARQUET_1_0,required,true,5,4"
  })
  public void testInvalidVectorLengths(WriterVersion version, String outer, boolean nested, int first, int second)
      throws IOException {
    MessageType fileSchema = schema(outer, 5, nested);
    List<Group> rows = listRows(fileSchema, first, second);
    if (nested) {
      rows.get(0).add("outer", rows.get(1).getGroup("outer", 0));
      rows = rows.subList(0, 1);
    }
    Path path = writeVectors(fileSchema, version, version == WriterVersion.PARQUET_2_0, rows);
    rewriteFooter(
        path,
        footer -> footer.getRow_groups()
            .get(0)
            .getColumns()
            .forEach(column -> column.getMeta_data().unsetStatistics()));
    MessageType list =
        MessageTypeParser.parseMessageType(fileSchema.toString().replace("FINITE_VECTOR(5)", "LIST"));
    int invalid = first == 5 || first == -1 ? second : first;
    String column = nested ? "[outer, v, list, element]" : "[v, list, element]";
    for (MessageType requested : List.of(fileSchema, list)) {
      assertThatThrownBy(() -> readGroups(path, requested))
          .isInstanceOf(ParquetDecodingException.class)
          .hasMessage("Invalid FINITE_VECTOR length for " + column + ": expected 5 elements, got "
              + Math.min(invalid, 6));
    }
  }

  @ParameterizedTest
  @CsvSource({"PARQUET_1_0,predicate", "PARQUET_2_0,legacy", "PARQUET_1_0,indexed", "PARQUET_2_0,indexed"})
  public void testInvalidFilteredVectorLengths(WriterVersion version, String mode) throws IOException {
    MessageType schema = new MessageType(
        "m",
        Types.required(INT32).named("id"),
        schema("required", 5, false).getType("v"));
    List<Group> rows = listRows(schema, 5, 4, 6, 5);
    for (int i = 0; i < rows.size(); i++) rows.get(i).append("id", i);
    Path path = writeVectors(schema, version, false, rows);
    FilterCompat.Filter filter = switch (mode) {
      case "legacy" -> FilterCompat.get(org.apache.parquet.filter.ColumnRecordFilter.column("id", equalTo(2)));
      case "predicate" -> FilterCompat.get(eq(intColumn("id"), 2));
      default -> FilterCompat.NOOP;
    };
    try (ParquetFileReader reader =
            ParquetFileReader.open(new LocalInputFile(java.nio.file.Path.of(path.toUri())));
        PageReadStore pages = mode.equals("indexed")
            ? reader.readFilteredRowGroup(
                0, RowRanges.builder().addSelectedRange(1, 2).build())
            : reader.readRowGroup(0)) {
      MessageColumnIO columns = new ColumnIOFactory().getColumnIO(schema, schema);
      RecordReader<Group> records = columns.getRecordReader(pages, new GroupRecordConverter(schema), filter);
      assertThatThrownBy(() -> {
            for (long i = 0; i < pages.getRowCount(); i++) records.read();
          })
          .isInstanceOf(ParquetDecodingException.class)
          .hasMessage("Invalid FINITE_VECTOR length for [v, list, element]: expected 5 elements, got 4");
    }
  }
}
