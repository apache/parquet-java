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
import org.junit.jupiter.params.provider.ValueSource;

class TestInterOpReadEmptyDataPages {
  private static final String CHANGESET = "0e00127a431f83388d38eebb22cf644d06e86a15";

  @ParameterizedTest
  @ValueSource(strings = {"empty_data_pages_v1.parquet", "empty_data_pages_v2.parquet"})
  void readsValuesAcrossEmptyPages(String fileName) throws IOException {
    Path file = new InterOpTester().GetInterOpFile(fileName, CHANGESET);
    try (ParquetReader<Group> reader =
        ParquetReader.builder(new GroupReadSupport(), file).build()) {
      assertThat(reader.read().getLong(0, 0)).isEqualTo(1L);
      assertThat(reader.read().getLong(0, 0)).isEqualTo(2L);
      assertThat(reader.read().getLong(0, 0)).isEqualTo(3L);
      assertThat(reader.read()).isNull();
    }
  }
}
