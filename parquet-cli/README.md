<!--
  - Licensed to the Apache Software Foundation (ASF) under one
  - or more contributor license agreements.  See the NOTICE file
  - distributed with this work for additional information
  - regarding copyright ownership.  The ASF licenses this file
  - to you under the Apache License, Version 2.0 (the
  - "License"); you may not use this file except in compliance
  - with the License.  You may obtain a copy of the License at
  -
  -   http://www.apache.org/licenses/LICENSE-2.0
  -
  - Unless required by applicable law or agreed to in writing,
  - software distributed under the License is distributed on an
  - "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  - KIND, either express or implied.  See the License for the
  - specific language governing permissions and limitations
  - under the License.
  -->

## Building

From the repository root, build the CLI and the modules it depends on:

```sh
./mvnw -pl parquet-cli -am -DskipTests clean package
```

## Running

The shaded runtime jar declares its main class in the manifest. From the
repository root, pass the command directly after the jar name:

```sh
hadoop jar parquet-cli/target/parquet-cli-*-runtime.jar version
```

### Running without the Hadoop command

To run the CLI with Java, add `dependency:copy-dependencies` to the build above.
This copies the CLI dependencies to `parquet-cli/target/dependency`:

```sh
./mvnw -pl parquet-cli -am -DskipTests clean package dependency:copy-dependencies
java -cp 'parquet-cli/target/classes:parquet-cli/target/dependency/*' org.apache.parquet.cli.Main version
```

Keep the shaded runtime jar off this classpath. It relocates Avro classes, which
changes method signatures and can cause a `NoSuchMethodError` (PARQUET-2142).

Define this alias and run the examples below from the repository root:

```sh
alias parquet='java -cp "parquet-cli/target/classes:parquet-cli/target/dependency/*" org.apache.parquet.cli.Main --dollar-zero parquet'
```

### Help

The `parquet` tool includes help for the included commands:

```
parquet help
```
```
Usage: parquet [options] [command] [command options]

  Options:

    -v, --verbose, --debug
        Print extra debugging information

  Commands:

    help
        Retrieves details on the functions of other commands
    version
        Print version of the Parquet CLI tool
    meta
        Print a Parquet file's metadata
    pages
        Print page summaries for a Parquet file
    dictionary
        Print dictionaries for a Parquet column
    check-stats
        Check Parquet files for corrupt page and column stats (PARQUET-251)
    schema
        Print the Avro schema for a file
    csv-schema
        Build a schema from a CSV data sample
    convert-csv
        Create a file from CSV data
    convert
        Create a Parquet file from a data file
    to-avro
        Create an Avro file from a data file
    cat
        Print the first N records from a file
    head
        Print the first N records from a file
    column-index
        Prints the column and offset indexes of a Parquet file
    column-size
        Print the column sizes of a parquet file
    prune
        (Deprecated: will be removed in 2.0.0, use rewrite command instead) Prune column(s) in a Parquet file and save it to a new file. The columns left are not changed.
    trans-compression
        (Deprecated: will be removed in 2.0.0, use rewrite command instead) Translate the compression from one to another (It doesn't support bloom filter feature yet).
    masking
        (Deprecated: will be removed in 2.0.0, use rewrite command instead) Replace columns with masked values and write to a new Parquet file
    footer
        Print the Parquet file footer in json format
    bloom-filter
        Check bloom filters for a Parquet column
    scan
        Scan all records from a file
    rewrite
        Rewrite one or more Parquet files to a new Parquet file
    size-stats
        Print size statistics for a Parquet file
    geospatial-stats
        Print geospatial statistics for a Parquet file

  Examples:

    # print information for meta
    parquet help meta

  See 'parquet help <command>' for more information on a specific command.
```

### Configuration Options

Place global options before the subcommand. Use `--property` for inline settings because Hadoop can consume the `--conf` alias as a file option.

- Use `--property key=value` to set a property. Repeat the option to set multiple properties.
- Use `--config-file path` to load a `.properties` or Hadoop `.xml` configuration file. An explicit `--property` value overrides the same property in the file.

```bash
parquet --property parquet.avro.write-parquet-uuid=true convert uuid.avro -o uuid.parquet

parquet --property parquet.avro.write-old-list-structure=false convert nullable-list.avro -o list.parquet

# Multiple properties
parquet --property parquet.avro.write-parquet-uuid=true \
  --property parquet.avro.write-old-list-structure=false \
  convert-csv input.csv -o csv.parquet --schema schema.avsc

# Configuration file
parquet --config-file config.properties convert nullable-list.avro -o list-from-config.parquet
```
