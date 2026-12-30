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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import org.apache.parquet.schema.MessageType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Updates the optional schema Spark uses for inference before consulting the Parquet schema. */
final class SparkSchemaMetadata {
  private static final Logger LOG = LoggerFactory.getLogger(SparkSchemaMetadata.class);
  private static final String SCHEMA_KEY = "org.apache.spark.sql.parquet.row.metadata";

  private SparkSchemaMetadata() {}

  static void renameColumns(
      Map<String, String> metadata, MessageType inputSchema, Map<String, String> renamedColumns) {
    metadata.computeIfPresent(SCHEMA_KEY, (key, schema) -> renameFields(schema, inputSchema, renamedColumns));
  }

  private static String renameFields(String schema, MessageType inputSchema, Map<String, String> renamedColumns) {
    ObjectMapper mapper = new ObjectMapper()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
    try {
      JsonNode root = mapper.readTree(schema);
      JsonNode fields = root.path("fields");
      if (!"struct".equals(root.path("type").textValue())
          || !fields.isArray()
          || fields.size() != inputSchema.getFieldCount()) {
        return schema;
      }
      for (int i = 0; i < fields.size(); i++) {
        JsonNode field = fields.get(i);
        String name = inputSchema.getFieldName(i);
        if (!name.equals(field.path("name").textValue())) {
          return schema;
        }
        if (renamedColumns.containsKey(name)) {
          renameField((ObjectNode) field, name, renamedColumns.get(name));
        }
      }
      return mapper.writeValueAsString(root);
    } catch (JsonProcessingException e) {
      // Spark can also store a legacy, non-JSON schema.
      LOG.warn("Cannot update field names in the Spark schema. Keeping the original metadata.");
      return schema;
    }
  }

  private static void renameField(ObjectNode field, String name, String newName) {
    field.put("name", newName);
    // Spark 4 stores collations by field path, e.g. "tags.element" for an array of strings.
    // Without the new prefix Spark falls back to binary comparison.
    if (!(field.path("metadata").path("__COLLATIONS") instanceof ObjectNode collations)) {
      return;
    }
    for (String path :
        collations.properties().stream().map(Map.Entry::getKey).toList()) {
      if (path.equals(name) || path.startsWith(name + ".")) {
        String renamed = newName + path.substring(name.length());
        if (!collations.has(renamed)) {
          collations.set(renamed, collations.remove(path));
        }
      }
    }
  }
}
