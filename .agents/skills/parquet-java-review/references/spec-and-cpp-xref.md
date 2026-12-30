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

# Spec and C++ cross-reference

Contents:

1. [Spec documents and the rules reviewers need most](#1-spec-documents-and-the-rules-reviewers-need-most)
2. [Which parquet-format version parquet-java builds against](#2-which-parquet-format-version-parquet-java-builds-against)
3. [Java ↔ C++ map](#3-java--c-map)
4. [Known Java/C++ differences (review traps)](#4-known-javac-differences-review-traps)
5. [Shared test files](#5-shared-test-files)
6. [Recipe for a PR](#6-recipe-for-a-pr)

Use this file in workflow steps 2 and 3 of `SKILL.md`. In this skill:

- **"The spec"** means [apache/parquet-format](https://github.com/apache/parquet-format). It is the normative source.
- **"C++"** means the Parquet implementation in [apache/arrow](https://github.com/apache/arrow) under [`cpp/src/parquet`](https://github.com/apache/arrow/tree/main/cpp/src/parquet). It is a reference implementation, not the spec. If Java and C++ differ, check what the spec requires before calling either one wrong.

Branch links (`master`, `main`) move. When a finding depends on specific lines, pin the link to a commit SHA, e.g. `https://github.com/apache/arrow/blob/<sha>/cpp/src/parquet/statistics.cc#L10-L20`.

## 1. Spec documents and the rules reviewers need most

| Document | What it decides |
|---|---|
| [README.md](https://github.com/apache/parquet-format/blob/master/README.md) | File layout, metadata, physical types, sort order, nested encoding (Dremel levels), data pages, column chunks. |
| [LogicalTypes.md](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md) | Logical types, including DECIMAL, FLOAT16, LIST, MAP, FINITE_VECTOR, GEOMETRY/GEOGRAPHY, VARIANT. |
| [`src/main/thrift/parquet.thrift`](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) | The wire structures. The comments on `Statistics`, `SizeStatistics`, `DataPageHeaderV2`, `ColumnOrder`, `ColumnIndex`, `OffsetIndex`, `ColumnMetaData`, and `FileMetaData` are normative. |
| [Encodings.md](https://github.com/apache/parquet-format/blob/master/Encodings.md), [AlpEncoding.md](https://github.com/apache/parquet-format/blob/master/AlpEncoding.md) | Which encodings are valid for which physical types, and their byte layouts. |
| [Compression.md](https://github.com/apache/parquet-format/blob/master/Compression.md) | Codec definitions. |
| [PageIndex.md](https://github.com/apache/parquet-format/blob/master/PageIndex.md) | ColumnIndex and OffsetIndex. |
| [BloomFilter.md](https://github.com/apache/parquet-format/blob/master/BloomFilter.md) | Split-block Bloom filters. |
| [Encryption.md](https://github.com/apache/parquet-format/blob/master/Encryption.md) | Modular encryption, algorithms, AAD. |
| [Geospatial.md](https://github.com/apache/parquet-format/blob/master/Geospatial.md) | CRS, edges, geospatial statistics. |
| [VariantEncoding.md](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md), [VariantShredding.md](https://github.com/apache/parquet-format/blob/master/VariantShredding.md) | Variant binary encoding and shredding. |
| [BinaryProtocolExtensions.md](https://github.com/apache/parquet-format/blob/master/BinaryProtocolExtensions.md) | Thrift extension field 32767. |
| [FormatChanges.md](https://github.com/apache/parquet-format/blob/master/FormatChanges.md), `CHANGES.md` | Format history. Check version-specific behavior against the matching release, not just master. |

Rules that come up most often in parquet-java reviews:

- **LIST and MAP compatibility.** Writers must produce the three-level structure. Readers must still accept historical two-level lists, a repeated primitive or multi-field group, and the `array` and `<parent>_tuple` names. Don't enforce field names on read. MAP keys are required and come first; the value may be optional or absent. Readers must recognize a misplaced legacy `MAP_KEY_VALUE`. See [LIST](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#backward-compatibility-rules) and [MAP](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#backward-compatibility-rules-1) backward-compatibility rules.
- **Statistics.** The deprecated `min`/`max` fields assume signed ordering. `min_value`/`max_value` follow `ColumnOrder` and may be bounds rather than observed values; `is_min_value_exact`/`is_max_value_exact` say which. A missing `null_count` or `nan_count` doesn't mean zero.
- **Sort order per type.** Unsigned integer logical types compare unsigned. DECIMAL compares by signed numeric value; byte-backed unscaled values are big-endian two's complement, so don't compare raw bytes unsigned. BYTE_ARRAY/strings compare unsigned lexicographic. Ignore INT96 statistics written under `TYPE_ORDER`.
- **Floating point.** Under `TYPE_ORDER`, writers leave NaN out of min/max, record `nan_count`, and write -0.0 for a zero min and +0.0 for a zero max. If a page is all NaN, no column index is written for that column chunk. `IEEE_754_TOTAL_ORDER` has its own NaN and zero rules; don't mix them up with `TYPE_ORDER`. FLOAT16 is FIXED_LEN_BYTE_ARRAY(2), little-endian.
- **SizeStatistics.** BYTE_ARRAY byte counts exclude the 4-byte PLAIN length prefix. Level histograms have `max_level + 1` buckets.
- **Data Page V2.** Pages start at a row boundary. Levels are RLE with no length prefix. A missing `is_compressed` means true.
- **Encodings.** DELTA_BINARY_PACKED: INT32/INT64 only. DELTA_LENGTH_BYTE_ARRAY: BYTE_ARRAY only. DELTA_BYTE_ARRAY: BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY. BYTE_STREAM_SPLIT: INT32/INT64, FLOAT/DOUBLE, FIXED_LEN_BYTE_ARRAY. New writers use PLAIN for dictionary pages and RLE_DICTIONARY for data pages. PLAIN_DICTIONARY is deprecated, but readers must keep handling it.
- **Compression.** LZ4 is deprecated because its Hadoop framing was never specified and implementations disagree. Use LZ4_RAW for interoperable files.
- **Page index.** ColumnIndex and OffsetIndex entries must line up one-to-one. For `null_pages[i]`, min/max are empty placeholder bytes, not real bounds. An ordered `boundary_order` doesn't mean neighboring pages can't overlap.
- **Bloom filters.** Split-block filters with 256-bit blocks, hashed with XXH64 using seed 0, one filter per column chunk. Check how the value is encoded before hashing and how the block is selected. False negatives are never allowed.
- **Geospatial.** The default CRS is OGC:CRS84. GEOMETRY uses planar edges; GEOGRAPHY doesn't. Bounding boxes skip NaN coordinates, and if X or Y is missing the whole box is omitted. `xmin > xmax` is valid and means the box wraps the antimeridian.
- **Variant.** Object field names must be unique and sorted, and metadata is shared across fields. When shredding, both `value` and `typed_value` may be non-null only for a partially shredded object. A missing value isn't the same as a Variant null.
- **Extensions.** Bytes in extension field 32767 must identify their own contents so that older readers can skip them.

## 2. Which parquet-format version parquet-java builds against

- The Thrift classes are generated from the vendored `parquet-format-structures/src/main/thrift/parquet.thrift`, configured in `parquet-format-structures/pom.xml`.
- `parquet-format-structures/src/main/thrift/parquet-format.version` records the upstream commit it came from (the commit behind parquet-format 2.14.0). `dev/update-parquet-thrift.sh` maintains the file. Treat it as the starting point, not proof the files are identical. The vendored file has had changes since, e.g. `FiniteVectorType`/`FINITE_VECTOR`.
- `thrift.version` in the root `pom.xml` is the Thrift compiler/library version, not the parquet-format version.
- A PR that changes `parquet.thrift` should match a change merged upstream in parquet-format. A change to the format itself needs a parquet-format discussion first; it can't originate in parquet-java.

To diff the vendored file against its upstream baseline and against master without changing the repo:

```bash
BASE=$(sed -n 's/^parquet-format.commit=//p' parquet-format-structures/src/main/thrift/parquet-format.version)
diff -u <(curl -fsSL "https://raw.githubusercontent.com/apache/parquet-format/$BASE/src/main/thrift/parquet.thrift") \
  parquet-format-structures/src/main/thrift/parquet.thrift
diff -u parquet-format-structures/src/main/thrift/parquet.thrift \
  <(curl -fsSL https://raw.githubusercontent.com/apache/parquet-format/master/src/main/thrift/parquet.thrift)
```

Arrow keeps its own copy of `parquet.thrift`, at `cpp/src/parquet/parquet.thrift`, and it isn't always in step with format master either.

## 3. Java ↔ C++ map

Java paths are relative to the repo root.

| Topic | C++ (`cpp/src/parquet/…`) | parquet-java |
|---|---|---|
| Schema and annotations | [`schema.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/schema.cc), [`types.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/types.cc) | `parquet-column/src/main/java/org/apache/parquet/schema/` (`LogicalTypeAnnotation`, `PrimitiveType`, `Types`) |
| Column and page I/O, levels | [`column_reader.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/column_reader.cc), [`column_writer.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/column_writer.cc), [`level_conversion.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/level_conversion.cc) | `parquet-column/src/main/java/org/apache/parquet/column/impl/` (`ColumnReaderImpl`, `ColumnWriterV1`, `ColumnWriterV2`) |
| Encodings | [`encoder.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/encoder.cc), [`decoder.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/decoder.cc), [`encoding.h`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/encoding.h) (there is no `encoding.cc`) | `parquet-column/src/main/java/org/apache/parquet/column/values/` (`delta`, `deltastrings`, `dictionary`, `bytestreamsplit`, `alp`, `fallback`, `factory`) |
| Metadata and statistics | [`metadata.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/metadata.cc), [`statistics.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/statistics.cc), [`size_statistics.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/size_statistics.cc), [`thrift_internal.h`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/thrift_internal.h) | `parquet-hadoop/.../format/converter/ParquetMetadataConverter.java`, `parquet-column/.../column/statistics/` |
| Page index | [`page_index.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/page_index.cc) | `parquet-column/.../internal/column/columnindex/` (`ColumnIndexBuilder`, `OffsetIndexBuilder`) |
| Bloom filters | [`bloom_filter.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/bloom_filter.cc), [`bloom_filter_reader.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/bloom_filter_reader.cc), [`bloom_filter_writer.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/bloom_filter_writer.cc) | `parquet-column/.../column/values/bloomfilter/BlockSplitBloomFilter.java` |
| Encryption | [`encryption/`](https://github.com/apache/arrow/tree/main/cpp/src/parquet/encryption) | `parquet-hadoop/.../crypto/` (`InternalFileEncryptor`, `InternalFileDecryptor`) |
| Writer/reader properties | [`properties.h`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/properties.h) | `parquet-column/.../column/ParquetProperties.java`, `parquet-hadoop/.../hadoop/ParquetWriter.java`, `ParquetOutputFormat.java`, `ParquetInputFormat.java` |
| Legacy-writer workarounds | `ApplicationVersion` in [`metadata.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/metadata.cc) | `parquet-column/.../CorruptStatistics.java`, `CorruptDeltaByteArrays.java`, `parquet-common/.../VersionParser.java` |
| Data-model bridge | [`arrow/schema.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/arrow/schema.cc), [`arrow/reader.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/arrow/reader.cc), [`arrow/writer.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/arrow/writer.cc) | Comparable in role only, since the data models differ: `parquet-avro` (`AvroSchemaConverter`), `parquet-protobuf` (`ProtoSchemaConverter`), `parquet-thrift` (`ThriftSchemaConverter`) |
| Geospatial | [`geospatial/statistics.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/geospatial/statistics.cc) | `parquet-column/.../column/statistics/geospatial/GeospatialStatistics.java` |
| Variant | [`arrow/schema.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/arrow/schema.cc), [`arrow/variant_test.cc`](https://github.com/apache/arrow/blob/main/cpp/src/parquet/arrow/variant_test.cc) | `parquet-variant/` (`Variant`, `VariantValueWriter`) |

Don't guess paths. List the directory first: `gh api repos/apache/arrow/contents/cpp/src/parquet --jq '.[].path'`.

## 4. Known Java/C++ differences (review traps)

These are snapshots, not spec requirements. Re-check the current code before citing one.

- **Defaults differ, and that's not a bug by itself.** Java defaults to writer version `PARQUET_1_0` (`ParquetProperties.DEFAULT_WRITER_VERSION`). C++'s `WriterProperties::Builder` defaults to format version `PARQUET_2_6` with data page V2; C++ sets format version and data page version separately. Both default to 1 MiB pages, dictionary encoding on, and a 20,000-row page limit. Java's row-group size is 128 MiB (bytes), while C++'s is 1,048,576 rows, so they aren't comparable. Java writes page checksums by default; C++ doesn't.
- **Dictionary encoding and fallback.** Java V1 writes PLAIN_DICTIONARY for both dictionary and data pages. Java V2 writes PLAIN plus RLE_DICTIONARY and may fall back to DELTA_BYTE_ARRAY or DELTA_BINARY_PACKED instead of PLAIN (`DefaultV1ValuesWriterFactory`, `DefaultV2ValuesWriterFactory`, `FallbackValuesWriter`). Java can also fall back when the first page compresses poorly. C++ falls back to PLAIN when the dictionary gets too large (`FallbackToPlainEncoding()` in `column_writer.cc`). Tests should cover reading a column chunk that switches encoding mid-chunk, not only dictionary-only files.
- **Truncating min/max.** Java truncates column-index bounds to 64 bytes by default; general statistics have no limit unless configured (`DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH`, `DEFAULT_STATISTICS_TRUNCATE_LENGTH`). When it truncates, `ParquetMetadataConverter` shortens the binary bounds. C++ defaults to a 4096-byte limit and drops an oversized min/max entirely instead of shortening it (`ApplyStatSizeLimits`). Never treat a bound as an exact value unless the exactness flags say so.
- **Deprecated `min`/`max`.** Both write the deprecated fields only for signed sort order (Java also writes them when min equals max). Readers must prefer `min_value`/`max_value` when they're present.
- **Old `created_by` workarounds.** Java ignores binary statistics when `created_by` is empty, unparseable, or from parquet-mr before 1.8.0, with an exception for CDH builds (`CorruptStatistics`). It also forces sequential DELTA_BYTE_ARRAY reads for files from old parquet-mr versions (PARQUET-246, `CorruptDeltaByteArrays`). C++ `ApplicationVersion::HasCorrectStatistics` uses its own version cutoffs, and returns true for unknown writers. Look at how each one is called before treating them as the same rule.
- **Nested types, INT96, FLOAT16.** C++'s Arrow writer uses compliant list naming and doesn't write INT96 by default; its reader handles `array` and `_tuple` lists and has a setting for the INT96 timestamp unit. Both implementations must read legacy schemas, and must handle FLOAT16 signed zeros and NaNs using the correct ordering rather than comparing bytes.
- **Page indexes and Bloom filters are optional.** C++ writes page indexes by default. Bloom filters are off by default in both. Java may skip the column index when page statistics are invalid (`ParquetFileWriter`). Neither byte-identical output nor the presence of an index is an interoperability requirement.

## 5. Shared test files

[apache/parquet-testing](https://github.com/apache/parquet-testing) has `data/` (valid files), `bad_data/` (should be rejected or handled safely, not treated as valid), `variant/`, and `shredded_variant/` (see its README for `cases.json` and the expected `.variant.bin` outputs).

parquet-java downloads them through `parquet-hadoop/src/test/java/org/apache/parquet/hadoop/InterOpTester.java`, which fetches a pinned parquet-testing commit and caches it under `target/parquet-testing/`. Existing users include `TestInterOpReadFloat16`, `TestInterOpReadFloatingPointNanCount`, `TestInterOpReadAlp`, `codec/TestInteropReadLz4RawCodec`, `TestInteropBloomFilter`, and `TestEncryptionOptions`. New interop tests should pin a commit and, where files exist, cover both directions: written by C++ and read by Java, and written by Java and read by C++.

## 6. Recipe for a PR

1. Work out what the PR touches: a physical or logical type, an encoding, a metadata field, statistics, an index, or file I/O. Search the vendored Thrift file and the matching Java module for the term.
2. Read the normative spec section and the Thrift comments next to the field, not just a search hit. If the PR changes `parquet.thrift`, diff it as shown in §2.
3. Find the C++ counterpart:

   ```bash
   gh api repos/apache/arrow/contents/cpp/src/parquet --jq '.[].path'
   curl -fsSL https://raw.githubusercontent.com/apache/arrow/main/cpp/src/parquet/statistics.cc | grep -n -E 'Float16|Comparator|NaN'
   ```

4. Compare the wire format, nullability, level and page boundaries, sort order, handling of older files, and defaults. Ask for interop tests in both directions when the change affects bytes on disk, and say in the review which cases weren't tested.
5. If C++ looks wrong, suggest opening an apache/arrow issue. If the spec is unclear, suggest raising it on the parquet-format repo or the dev@parquet.apache.org list.
