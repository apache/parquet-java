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

import java.io.IOException;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TestInterOpReadAllNullPages {
  private static final String CHANGESET = "dd09f3582a7aa86ad6cc6d8445972c845b7b9698";

  // Definition levels still describe rows when all values are null. The Snappy page
  // has no value bytes. The Zstandard file has an empty dictionary and ten null rows.
  @ParameterizedTest
  @CsvSource({"datapage_v2_empty_datapage.snappy.parquet, 1", "page_v2_empty_compressed.parquet, 10"})
  void readsAllNullRows(String fileName, int expectedRows) throws IOException {
    Path file = new InterOpTester().GetInterOpFile(fileName, CHANGESET);
    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), file).build()) {
      for (int i = 0; i < expectedRows; i++) {
        Group row = reader.read();
        assertThat(row).as("row %s", i).isNotNull();
        assertThat(row.getFieldRepetitionCount(0)).as("row %s", i).isZero();
      }
      assertThat(reader.read()).isNull();
    }
  }
}
