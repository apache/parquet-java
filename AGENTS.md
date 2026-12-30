<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Agent guidelines

Reference documentation for AI agents working in this repository. Read the
linked document for the task at hand rather than loading everything up front.

## Tests

The [developer container](./dev/docker/README.md) is an optional starting point
for a local Java, Maven, and Thrift test environment. Tests can also run directly
on the host when the required toolchain is installed.

Tests use **JUnit 5 + [AssertJ](https://assertj.github.io/doc/)**. Before writing,
reviewing, or migrating tests, read the relevant guide under
[`agents/docs/`](./agents/docs):

- Writing or reviewing tests → [`agents/docs/writing-tests.md`](./agents/docs/writing-tests.md)
- Migrating JUnit 4 tests → [`agents/docs/migrating-tests.md`](./agents/docs/migrating-tests.md)

## Skills

Project skills live in [`.agents/skills/`](./.agents/skills) (symlinked as
`.claude/skills/`). To review a pull request the way the committers do, including
checks against the Parquet spec (apache/parquet-format) and the Parquet C++
implementation (apache/arrow), follow
[`.agents/skills/parquet-java-review/SKILL.md`](./.agents/skills/parquet-java-review/SKILL.md).
