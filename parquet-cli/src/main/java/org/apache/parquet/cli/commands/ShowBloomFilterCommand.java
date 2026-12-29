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

package org.apache.parquet.cli.commands;

import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.apache.commons.text.TextStringBuilder;
import org.apache.parquet.Preconditions;
import org.apache.parquet.cli.BaseCommand;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.hadoop.BloomFilterReader;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.InvalidRecordException;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.slf4j.Logger;

@Parameters(commandDescription = "Show bloom filter metadata or check values for a Parquet column")
public class ShowBloomFilterCommand extends BaseCommand {

  public ShowBloomFilterCommand(Logger console) {
    super(console);
  }

  @Parameter(description = "<parquet path>")
  String file;

  @Parameter(
      names = {"-c", "--column"},
      description = "Show or check the bloom filter for the given column only")
  String columnPath;

  @Parameter(
      names = {"-v", "--values"},
      description = "Check if the given values match bloom filter (requires --column)")
  List<String> testValues;

  @Override
  public int run() throws IOException {
    Preconditions.checkArgument(file != null, "A Parquet file is required.");
    Preconditions.checkArgument(columnPath != null || testValues == null, "--values requires --column");

    try (ParquetFileReader reader = createParquetFileReader(file)) {
      MessageType schema = reader.getFileMetaData().getSchema();
      PrimitiveType type = columnPath == null ? null : leafType(schema);

      int rowGroupIndex = 0;
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        console.info(String.format(
            "\nRow group %d: \n%s", rowGroupIndex, new TextStringBuilder(80).appendPadding(80, '-')));

        if (testValues == null) {
          showMetadata(reader, block);
        } else {
          checkValues(reader, block, type);
        }
        ++rowGroupIndex;
      }
    }
    return 0;
  }

  private PrimitiveType leafType(MessageType schema) {
    try {
      Type type = schema.getType(columnPath.split("\\.", -1));
      Preconditions.checkArgument(type.isPrimitive(), "%s is not a leaf column", columnPath);
      return type.asPrimitiveType();
    } catch (InvalidRecordException e) {
      throw new IllegalArgumentException("Schema doesn't have column: " + columnPath, e);
    }
  }

  private void checkValues(ParquetFileReader reader, BlockMetaData block, PrimitiveType type) {
    Optional<ColumnChunkMetaData> maybeColumnMeta = block.getColumns().stream()
        .filter(c -> columnPath.equals(c.getPath().toDotString()))
        .findFirst();
    if (maybeColumnMeta.isEmpty()) {
      console.info("column {} doesn't exist.", columnPath);
      return;
    }

    BloomFilterReader bloomFilterReader = reader.getBloomFilterDataReader(block);
    BloomFilter bloomFilter = bloomFilterReader.readBloomFilter(maybeColumnMeta.get());
    if (bloomFilter == null) {
      console.info("column {} has no bloom filter", columnPath);
      return;
    }

    for (String value : testValues) {
      if (bloomFilter.findHash(bloomFilter.hash(getOriginalType(value, type)))) {
        console.info("value {} maybe exists.", value);
      } else {
        console.info("value {} NOT exists.", value);
      }
    }
  }

  private void showMetadata(ParquetFileReader reader, BlockMetaData block) throws IOException {
    BloomFilterReader bloomFilterReader = reader.getBloomFilterDataReader(block);
    for (ColumnChunkMetaData column : block.getColumns()) {
      String path = column.getPath().toDotString();
      if (columnPath != null && !columnPath.equals(path)) {
        continue;
      }
      console.info("bloom filter for column {}:", path);
      BloomFilter bloomFilter = bloomFilterReader.readBloomFilter(column);
      if (bloomFilter == null) {
        console.info("NONE");
      } else {
        console.info("Hash strategy: {}", bloomFilter.getHashStrategy());
        console.info("Algorithm: {}", bloomFilter.getAlgorithm());
        console.info("Compression: {}", bloomFilter.getCompression());
        console.info("Bitset size: {}", bloomFilter.getBitsetSize());
      }
    }
  }

  private Object getOriginalType(String value, PrimitiveType type) {
    switch (type.getPrimitiveTypeName()) {
      case BINARY:
        return Binary.fromString(value);
      case INT32:
        return Integer.valueOf(value);
      case INT64:
        return Long.valueOf(value);
      case FLOAT:
        return Float.valueOf(value);
      case DOUBLE:
        return Double.valueOf(value);
      default:
        throw new IllegalArgumentException("Unknown type: " + type.getPrimitiveTypeName());
    }
  }

  @Override
  public List<String> getExamples() {
    return Arrays.asList(
        "# Show bloom filter metadata for all columns",
        "sample.parquet",
        "# Show bloom filter metadata for column 'col'",
        "-c col sample.parquet",
        "# Check values against the bloom filter for column 'col'",
        "-c col -v 1,2,3 sample.parquet");
  }
}
