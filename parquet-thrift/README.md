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

## Available options via Hadoop Configuration

### Configuration for reading

| Name | Type | Description |
|------|------|-------------|
| `parquet.thrift.read.class` | `String` | Fully qualified Thrift class name. Set this if you did not pass a class to `ThriftReadSupport` and the file metadata cannot identify one. |
| `parquet.thrift.converter.class` | `String` | Fully qualified record converter class name. Defaults to `TBaseRecordConverter`. |
| `parquet.thrift.column.projection.globs` | `String` | Semicolon-separated field patterns. Use dots for nested fields. Each expanded pattern must match at least one column. |
| `parquet.thrift.column.filter` | `String` | Deprecated projection filter. Use `parquet.thrift.column.projection.globs` for new code. |

`setStrictFieldProjectionFilter` sets `parquet.thrift.column.projection.globs`.
For example, this projection selects the nested field `name.first_name` and the
top-level field `email`:

```java
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.thrift.ThriftReadSupport;

Configuration conf = new Configuration();
ThriftReadSupport.setStrictFieldProjectionFilter(conf, "name.first_name;email");
```

Selecting `name` includes all its nested fields. Choose only one projection
mechanism per read. `ThriftReadSupport` rejects configurations that combine the
two filters or use either filter with `parquet.read.schema`.

When migrating from the deprecated `parquet.thrift.column.filter` to
`parquet.thrift.column.projection.globs`, note that the old filter separates
nested fields with `/` (for example `name/first_name`), while the strict filter
uses `.` (for example `name.first_name`), so rewrite patterns accordingly.

### Configuration for writing
**Todo:** Add all write configs
| Name                                    | Type      | Description                                                          |
|-----------------------------------------|-----------|----------------------------------------------------------------------|
| `parquet.thrift.write-three-level-lists`| `boolean` | Write lists with 3-level structure to allow list and list elements to be nullable. When set to `true`, lists will be written as per https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#lists|
