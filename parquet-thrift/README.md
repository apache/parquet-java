<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
  -->

# Apache Thrift Integration

**Todo:** Add a description and examples on how to use Parquet-Thrift integration.

## Checking enum compatibility

`CompatibilityRunner compare-json` requires every existing enum name to keep its
numeric ID. Adding `FIRST = 1` alongside `ONE = 1` is compatible. Replacing
`ONE = 1` with `FIRST = 1` fails the check even though the ID stays the same.

Thrift's binary and compact protocols encode the numeric ID, so this rename is
wire-compatible. Parquet stores the enum name. With the original Thrift descriptor
in the file footer, the reader can map `ONE` back to `1`. Without that descriptor,
the reader looks up `ONE` in the new Thrift class and fails if the name is missing.

## Available options via Hadoop Configuration

### Configuration for reading
**Todo:** Add read configs

### Configuration for writing
**Todo:** Add all write configs
| Name                                    | Type      | Description                                                          |
|-----------------------------------------|-----------|----------------------------------------------------------------------|
| `parquet.thrift.write-three-level-lists`| `boolean` | Write lists with 3-level structure to allow list and list elements to be nullable. When set to `true`, lists will be written as per https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#lists|
