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

# Hadoop integration

**Todo:** Add a description

## Properties

It's possible to configure the [ParquetInputFormat](https://github.com/apache/parquet-mr/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ParquetInputFormat.java) / [ParquetOutputFormat](https://github.com/apache/parquet-mr/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ParquetOutputFormat.java) with Hadoop config or programmatically with setters.


**Example:**
```java
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.Job;

Configuration conf = new Configuration();
conf.set("parquet.page.size","128");

Job writeJob = new Job(conf);
ParquetOutputFormat.setBlockSize(writeJob, 1024);

```

## Class: ParquetOutputFormat

**Property:** `parquet.summary.metadata.level`  
**Description:** Write summary files in the same directory as parquet files.  
If this property is set to `all`, write both summary file with row group info to _metadata and summary file without row group info to _common_metadata.  
If it is `common_only`, write only the summary file without the row group info to _common_metadata.  
If it is `none`, don't write summary files.  
**Default value:** `all`

---

**Property:** `parquet.enable.summary-metadata`  
**Description:** This property is deprecated, use `parquet.summary.metadata.level` instead.  
If it is `true`, it similar to `parquet.summary.metadata.level` with `all`. If it is `false`, it is similar to `NONE`.   
**Default value:** `true`  

---

**Property:** `parquet.block.size`  
**Description:** The block size in bytes. This property depends on the file system:

- If the file system (FS) used supports blocks like HDFS, the block size will be the maximum between the default block size of FS and this property. And the row group size will be equal to this property.  
  - block_size = max(default_fs_block_size, parquet.block.size)  
  - row_group_size = parquet.block.size`

- If the file system used doesn't support blocks, then this property will define the row group size.

Note that larger values of row group size will improve the IO when reading but consume more memory when writing  
**Default value:** `134217728` (128 MB)  

---

**Property:** `parquet.page.size`  
**Description:** The page size in bytes is for compression. When reading, each page can be decompressed independently.  
A block is composed of pages. The page is the smallest unit that must be read fully to access a single record.
If this value is too small, the compression will deteriorate.  
**Default value:** `1048576` (1 MB)

---

**Property:** `parquet.compression`  
**Description:** The compression algorithm used to compress pages. This property supersedes `mapred.output.compress*`.  
It can be `uncompressed`, `snappy`, `gzip`, `lzo`, `brotli`, `lz4`, `zstd` and `lz4_raw`.  
If `parquet.compression` is not set, the following properties are checked:
 * mapred.output.compress=true
 * mapred.output.compression.codec=org.apache.hadoop.io.compress.SomeCodec

Note that custom codecs are explicitly disallowed. Only one of Snappy, GZip, LZO, LZ4, Brotli or ZSTD is accepted.  
**Default value:** `uncompressed`

---

**Property:** `parquet.write.support.class`  
**Description:** The write support class to convert the records written to the OutputFormat into the events accepted by the record consumer.  
Usually provided by a specific ParquetOutputFormat subclass and it should be the descendant class of `org.apache.parquet.hadoop.api.WriteSupport`

---

**Property:** `parquet.enable.dictionary`  
**Description:** Whether to enable or disable dictionary encoding. If it is true, then the dictionary encoding is enabled for all columns.  
If it is false, then the dictionary encoding is disabled for all columns.  
It is possible to enable or disable the encoding for some columns by specifying the column name in the property.  
Note that all configurations of this property will be combined (See the following example).  
**Default value:** `true`  
**Example:**
```java
// Enable dictionary encoding for all columns
conf.set("parquet.enable.dictionary", true);
// Disable dictionary encoding for 'column.path'
conf.set("parquet.enable.dictionary#column.path", false);
// The final configuration will be: Enable dictionary encoding for all columns except 'column.path'
```

---

**Property:** `parquet.enable.pfor`  
**Description:** Whether to write INT32 and INT64 columns with the PFOR (patched frame of reference) encoding.
It applies to columns that are not dictionary encoded, and to dictionary-encoded columns once they fall back to their
non-dictionary encoding. It applies at both writer versions. A column cannot use both PFOR and byte stream split, and
the writer rejects that configuration. It is possible to enable or disable the encoding for some columns by specifying the column name in the property.  
**Default value:** `false`  
**Example:**
```java
// Enable PFOR for all INT32 and INT64 columns
conf.setBoolean("parquet.enable.pfor", true);
// Disable PFOR for 'column.path'
conf.setBoolean("parquet.enable.pfor#column.path", false);
```

---

**Property:** `parquet.enable.pfor.delta`  
**Description:** Whether PFOR may encode a vector of values as the differences between neighboring values. The writer
decides per vector, keeping whichever of the two encodings is smaller, so the setting only allows the choice. It has
an effect only on columns that PFOR encodes, and it can be set per column like `parquet.enable.pfor`.  
**Default value:** `true`  
**Example:**
```java
// Enable PFOR for all INT32 and INT64 columns
conf.setBoolean("parquet.enable.pfor", true);
// Keep 'column.path' to packed values, without the delta mode
conf.setBoolean("parquet.enable.pfor.delta#column.path", false);
```

---

**Property:** `parquet.enable.pfor.fastlanes.delta`  
**Description:** Whether PFOR stores each delta vector of a full block of 1024 INT32 values in FastLanes' FL_ORDER,
which splits the vector's running sum into 32 lane sums that a reader can compute independently. Each such vector
stores 31 32-bit lane bases after its start value, 124 bytes per 1024 values or about 1 bit per value, which is a
large share of a page whose differences pack to a few bits. Non-delta vectors, partial vectors and INT64 columns stay
sequential, and the option has no effect with the delta mode off. With the delta mode on, every INT32 page declares
packing mode 1, including a page that holds no FL_ORDER vector, and a reader that predates packing mode 1 rejects it.
It can be set per column like `parquet.enable.pfor`.  
**Default value:** `false`  
**Example:**
```java
// Enable PFOR for all INT32 and INT64 columns
conf.setBoolean("parquet.enable.pfor", true);
// Store the delta vectors of 'column.path' in FL_ORDER
conf.setBoolean("parquet.enable.pfor.fastlanes.delta#column.path", true);
```

---

**Property:** `parquet.dictionary.page.size`  
**Description:** The dictionary page size works like the page size but for dictionary.  
There is one dictionary page per column per row group when dictionary encoding is used.  
**Default value:** `1048576` (1 MB)

---

**Property:** `parquet.validation`  
**Description:** Whether to turn on validation using the schema.  
**Default value:** `false`

---

**Property:** `parquet.writer.version`  
**Description:** The writer version. It can be either `PARQUET_1_0` or `PARQUET_2_0`.  
`PARQUET_1_0` and `PARQUET_2_0` refer to DataPageHeaderV1 and DataPageHeaderV2.  
The v2 pages store levels uncompressed while v1 pages compress levels with the data.  
For more details, see the [thrift definition](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift).  
**Default value:** `PARQUET_1_0`  

---

**Property:** `parquet.memory.pool.ratio`  
**Description:** The memory manager balances the allocation size of each Parquet writer by resize them averagely.  
If the sum of each writer's allocation size is less than the total memory pool, the memory manager keeps their original value.  
If the sum exceeds, it decreases the allocation size of each writer by this ratio.  
This property should be between 0 and 1.  
**Default value:** `0.95`

---

**Property:** `parquet.memory.min.chunk.size`  
**Description:** The minimum allocation size in byte per Parquet writer. If the allocation size is less than the minimum, the memory manager will fail with an exception.  
**Default value:** `1048576` (1 MB)

---

**Property:** `parquet.writer.max-padding`  
**Description:** The maximum size in bytes allowed as padding to align row groups. This is also the minimum size of a row group.  
**Default value:** `8388608` (8 MB)

---

**Property:** `parquet.page.size.row.check.min`  
**Description:** The frequency of checks of the page size limit will be between
`parquet.page.size.row.check.min` and `parquet.page.size.row.check.max`.  
If the frequency is high, the page size will be accurate.  
If the frequency is low, the performance will be better.  
**Default value:** `100`

---

**Property:** `parquet.page.size.row.check.max`  
**Description:** The frequency of checks of the page size limit will be between
`parquet.page.size.row.check.min` and `parquet.page.size.row.check.max`.  
If the frequency is high, the page size will be accurate.  
If the frequency is low, the performance will be better.  
**Default value:** `10000`

---

**Property:** `parquet.page.value.count.threshold`  
**Description:** The value count threshold within a Parquet page used on each page check.  
**Default value:** `Integer.MAX_VALUE / 2`

---

**Property:** `parquet.page.size.check.estimate`  
**Description:** If it is true, the column writer estimates the size of the next page.  
It prevents issues with rows that vary significantly in size.  
**Default value:** `true`

---

**Property:** `parquet.columnindex.truncate.length`  
**Description:** The [column index](https://github.com/apache/parquet-format/blob/master/PageIndex.md) containing min/max and null count values for the pages in a column chunk.  
This property is the length to be used for truncating binary values if possible in a binary column index.  
**Default value:** `64`  

---

**Property:** `parquet.statistics.truncate.length`  
**Description:** The length which the min/max binary values in row groups tried to be truncated to.  
**Default value:** `2147483647`

---

**Property:** `parquet.bloom.filter.enabled`  
**Description:** Whether to enable writing bloom filter.  
If it is true, the bloom filter will be enabled for all columns. If it is false, it will be disabled for all columns.  
It is also possible to enable it for some columns by specifying the column name within the property followed by #.  
**Default value:** `false`  
**Example:**
```java
// Enable the bloom filter for all columns
conf.set("parquet.bloom.filter.enabled", true);
// Disable the bloom filter for the column 'column.path'
conf.set("parquet.bloom.filter.enabled#column.path", false);
// The bloom filter will be enabled for all columns except 'column.path'
```

---

**Property:** `parquet.bloom.filter.adaptive.enabled`  
**Description:** Whether to enable writing adaptive bloom filter.  
If it is true, the bloom filter will be generated with the optimal bit size 
according to the number of real data distinct values. If it is false, it will not take effect.
Note that the maximum bytes of the bloom filter will not exceed `parquet.bloom.filter.max.bytes` configuration (if it is 
set too small, the generated bloom filter will not be efficient).  
**Default value:** `false`

---

**Property:** `parquet.bloom.filter.candidates.number`  
**Description:** The number of candidate bloom filters written at the same time.  
When `parquet.bloom.filter.adaptive.enabled` is true, multiple candidate bloom filters will be inserted 
at the same time, finally a bloom filter with the optimal bit size will be selected and written to the file.  
**Default value:** `5`

---

**Property:** `parquet.bloom.filter.expected.ndv`  
**Description:** The expected number of distinct values in a column, it is used to compute the optimal size of the bloom filter.  
Note that if this property is not set, the bloom filter will use the maximum size.  
If this property is set for a column, then no need to enable the bloom filter with `parquet.bloom.filter.enabled` property.  
**Example:**
```java
// The bloom filter will be enabled for 'column.path' with expected number of distinct values equals to 200
conf.set("parquet.bloom.filter.expected.ndv#column.path", 200)
```

---

**Property:** `parquet.bloom.filter.fpp`  
**Description:** The maximum expected false positive probability for the bloom filter in a column. Combined with `ndv`, `fpp` is
used to compute the optimal size of the bloom filter.
Note that if this property is not set, the default value 0.01 is used.  
**Example:**
```java
// The bloom filter will be enabled for 'column.path' with expected number of distinct values equals to 200 and maximum expected false positive probability sets to 0.02
conf.set("parquet.bloom.filter.expected.ndv#column.path", 200)
conf.set("parquet.bloom.filter.fpp#column.path", 0.02)
```

---

**Property:** `parquet.bloom.filter.max.bytes`  
**Description:** The maximum number of bytes for a bloom filter bitset.  
**Default value:** `1048576` (1MB)

---

**Property:** `parquet.decrypt.off-heap.buffer.enabled`  
**Description:** Whether to use direct buffers to decrypt encrypted files. This should be set to 
true if the reader is using a `DirectByteBufferAllocator`  
**Default value:** `false`

---

**Property:** `parquet.block.row.count.limit`  
**Description:** The maximum number of rows per row group.  
**Default value:** `2147483647` (Integer.MAX_VALUE)

---
**Property:** `parquet.page.row.count.limit`  
**Description:** The maximum number of rows per page.  
**Default value:** `20000`

---

**Property:** `parquet.content-defined-chunking.enabled`  
**Description:** EXPERIMENTAL: Whether to also end data pages at content defined chunk boundaries, as Arrow C++
and arrow-rs do, so that files sharing runs of values share pages for deduplicating storage.  
**Default value:** `false`

---

**Property:** `parquet.content-defined-chunking.min.size`  
**Description:** The minimum content defined chunk size in bytes.  
**Default value:** `262144` (256 KiB)

---

**Property:** `parquet.content-defined-chunking.max.size`  
**Description:** The maximum content defined chunk size in bytes.  
**Default value:** `1048576` (1 MiB)

---

**Property:** `parquet.content-defined-chunking.norm.level`  
**Description:** The normalization level of content defined chunking. Higher levels find chunk
boundaries more often, improving deduplication at the cost of more small pages.  
**Default value:** `0`

---

**Property:** `parquet.page.write-checksum.enabled`  
**Description:** Whether to write out page level checksums.  
**Default value:** `true`

---

**Property:** `parquet.crypto.factory.class`  
**Description:** Class implementing EncryptionPropertiesFactory.  
**Default value:** None. If not set, the file won't be encrypted by a crypto factory. 

## Class: ParquetInputFormat

**Property:** `parquet.read.support.class`  
**Description:** The read support class that is used in
ParquetInputFormat to materialize records. It should be a the descendant class of `org.apache.parquet.hadoop.api.ReadSupport`

---

**Property:** `parquet.read.filter`  
**Description:** The filter class name that implements `org.apache.parquet.filter.UnboundRecordFilter`. This class is for the old filter API in the package `org.apache.parquet.filter`, it filters records during record assembly.

---

 **Property:** `parquet.private.read.filter.predicate`  
 **Description:** The filter object used in the new filter API in the package `org.apache.parquet.filter2.predicate`
 Note that this object should implements `org.apache.parquet.filter2.FilterPredicate` and the value of this property should be a gzip compressed base64 encoded java serialized object.  
 The new filter API can filter records or filter entire row groups of records without reading them at all.

**Notes:**
- User should either use the old filter API (`parquet.read.filter`) or the new one (`parquet.private.read.filter.predicate`). It is recommended to use the new API.
- It is also recommended to set the filter manually with [ParquetInputFormat.setFilterPredicate](https://github.com/apache/parquet-mr/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ParquetInputFormat.java#L217-L227) instead of setting this property.
- The property `parquet.private.read.filter.predicate.human.readable` contains the filter in a human readable format. It is used only for debugging.

---

**Property:** `parquet.strict.typing`  
**Description:** Whether to enable type checking for conflicting schema.  
**Default value:** `true`

---

**Property:** `parquet.filter.record-level.enabled`  
**Description:** Whether record-level filtering is enabled.  
**Default value:** `true`

---

**Property:** `parquet.filter.stats.enabled`  
**Description:** Whether row group stats filtering is enabled.  
**Default value:** `true`

---

**Property:** `parquet.filter.dictionary.enabled`  
**Description:** Whether row group dictionary filtering is enabled.  
**Default value:** `true`

---

**Property:** `parquet.filter.columnindex.enabled`  
**Description:** Whether column index filtering of pages is enabled.  
**Default value:** `true`

---

**Property:** `parquet.page.verify-checksum.enabled`  
**Description:** whether page level checksum verification is enabled.  
**Default value:** `false`

---

**Property:** `parquet.filter.bloom.enabled`  
**Description:** whether row group bloom filtering is enabled.  
**Default value:** `true`

---

**Property:** `parquet.task.side.metadata`  
**Description:** Whether to turn on or off task side metadata loading:
   * If true then metadata is read on the task side and some tasks may finish immediately.
   * If false metadata is read on the client which is slower if there is a lot of metadata but tasks will only be spawn if there is work to do.

**Default value:** `true`

---

**Property:** `parquet.split.files`  
**Description:** If it is false, files are read sequentially.  
**Default value:** `true`

## Class: ReadSupport

**Property:** `parquet.read.schema`  
**Description:** The read projection schema.

## Class: UnmaterializableRecordCounter

**Property:** `parquet.read.bad.record.threshold`  
**Description:** The percentage of bad records to tolerate.  
**Default value:** `0`

## Class: ZstandardCodec

**Property:** `parquet.compression.codec.zstd.bufferPool.enabled`  
**Description:** If it is true, [RecyclingBufferPool](https://github.com/luben/zstd-jni/blob/master/src/main/java/com/github/luben/zstd/RecyclingBufferPool.java) is used.  
**Default value:** `true`

---

**Property:** `parquet.compression.codec.zstd.level`  
**Description:** The compression level of ZSTD. The valid range is 1~22. Generally the higher compression level, the higher compression ratio can be achieved, but the writing time will be longer.  
**Default value:** `3`

---

**Property:** `parquet.compression.codec.zstd.workers`  
**Description:** The number of threads will be spawned to compress in parallel. More workers improve speed, but also increase memory usage. When it is 0, it works as single-threaded mode.  
**Default value:** `0`

## Class: ParquetReadOptions

**Property:** `parquet.read.allocation.size`

**Description:** Size in bytes used to split planned column-chunk ranges into read buffers.
For vectored IO, this limits the length of each range requested from the filesystem.
Filesystems may merge or align ranges for checksums and allocate larger buffers.
This setting does not limit other allocations, such as footer reads or decoding, or total memory use.

**Default value:** `8388608` (8 MiB)

## Class: HadoopReadOptions

**Property:** `parquet.crypto.factory.class`  
**Description:** Class implementing DecryptionPropertiesFactory.  
**Default value:** None. If not set, the file won't be decrypted by a crypto factory.

## Class: PropertiesDrivenCryptoFactory

**Property:** `parquet.encryption.column.keys`  
**Description:** List of columns to encrypt, with master key IDs (see HIVE-21848). 
Format: `<masterKeyID>:<colName>,<colName>;<masterKeyID>:<colName>...`. 
Unlisted columns are not encrypted.
Note: nested column names must be specified as full dot-separated paths for each leaf column.  
**Default value:** None.

---

**Property:** `parquet.encryption.footer.key`  
**Description:** Master key ID for footer encryption/signing.  
**Default value:** None.

---

**Property:** `parquet.encryption.complete.columns`  
**Description:** Complete column encryption - if set to `true`, unlisted columns are encrypted (using the footer master key).  
**Default value:** `false`

---

**Property:** `parquet.encryption.uniform.key`  
**Description:** Master key ID for uniform encryption of all columns and footer. If set, `column.keys` and `footer.key` parameters should not be used.  
**Default value:** None.

---

**Property:** `parquet.encryption.algorithm`  
**Description:** Parquet encryption algorithm. Can be `AES_GCM_V1` or `AES_GCM_CTR_V1`.  
Since 1.19.0, DataPageV2 pages of encrypted columns encrypt the repetition and definition levels with the values,
as the specification requires. Earlier versions wrote the levels in plaintext. Version 1.19.0 reads both layouts.
Versions 1.18 and earlier cannot read the new pages: with `AES_GCM_V1` decryption fails, and with `AES_GCM_CTR_V1`
they can return wrong values and nulls without an error. Upgrade readers to 1.19.0 before writers.  
**Default value:** `AES_GCM_V1`

---

**Property:** `parquet.encryption.plaintext.footer`  
**Description:** Write files in plaintext footer mode, that makes many footer fields visible (e.g. schema) but allows legacy readers to access unencrypted columns. The plaintext footer is signed with the footer key. 
If `false`, write files in encrypted footer mode, that fully encrypts the footer, and signs it with the footer key.  
**Default value:** `false`

---

**Property:** `parquet.encryption.kms.client.class`  
**Description:** Class implementing the KmsClient interface. "KMS" stands for “key management service”. The Client will interact with a KMS Server to wrap/unrwap encryption keys.  
**Default value:** None

KMS clients can also be supplied programmatically when they require constructor-injected dependencies:

```java
KeyToolkit.setKmsClientFactory(
    configuration,
    (conf, kmsInstanceID, kmsInstanceURL, accessToken) -> new CustomKmsClient(dependency));
try {
  // Construct and close readers and writers using configuration or its copies.
} finally {
  KeyToolkit.removeKmsClientFactory(configuration);
}
```

A registered factory takes precedence over `parquet.encryption.kms.client.class`. Each invocation must return a
distinct, uninitialized `KmsClient`; `KeyToolkit` initializes and caches it. The factory can be invoked concurrently
for different access-token and KMS-instance combinations, so it must be thread-safe.

Copies of the `Configuration` in the same JVM share the registration and its caches. A configuration deserialized in
another JVM must register the factory there before use. Call `removeKmsClientFactory` only after all readers and writers
using the configuration and its copies have closed. Registering another factory for the configuration or one of its
copies replaces the previous factory and clears the registration's caches.

---

**Property:** `parquet.encryption.kms.instance.id`  
**Description:** ID of the KMS instance that will be used for encryption (if multiple KMS instances are available).  
**Default value:** `DEFAULT`

---

**Property:** `parquet.encryption.kms.instance.url`  
**Description:** URL of the KMS instance.  
**Default value:** `DEFAULT`

---

**Property:** `parquet.encryption.kms.enable.url.read`  
**Description:** If a KMS URL is set by writers, it will be stored in the key material. However, by default, it will not be
given to readers because the storage is untrusted. Readers that need the URL should set the KMS URL property.
If they cannot do so, they can enable retrieving the KMS URL from the stored key material by setting this parameter
to `true`. KMS client implementations must validate the URL value and use authentication to prevent key material
tampering attacks that could, for example, result in a KMS access token being sent to a malicious URL endpoint.  
**Default value:** `false`

---

**Property:** `parquet.encryption.key.access.token`  
**Description:** Authorization token that will be passed to KMS.  
**Default value:** `DEFAULT`

---

**Property:** `parquet.encryption.double.wrapping`  
**Description:** Use double wrapping - where data encryption keys (DEKs) are encrypted with key encryption keys (KEKs), which in turn are encrypted with master keys.
If `false`, DEKs are directly encrypted with master keys, KEKs are not used.  
**Default value:** `true`

---

**Property:** `parquet.encryption.cache.lifetime.seconds`  
**Description:** Lifetime of cached entities (key encryption keys, local wrapping keys, KMS client objects).  
**Default value:** `600` (10 minutes)

---

**Property:** `parquet.encryption.key.material.store.internally`  
**Description:** Store key material inside Parquet file footers; this mode doesn’t produce additional files. 
If `false`, key material is stored in separate new files, created in the same folder - this mode enables key rotation for immutable Parquet files.  
**Default value:** `true`

---

**Property:** `parquet.encryption.data.key.length.bits`  
**Description:** Length of data encryption keys (DEKs), randomly generated by parquet key management tools. Can be 128, 192 or 256 bits.  
**Default value:** `128`

---

**Property:** `parquet.encryption.kek.length.bits`  
**Description:** Length of key encryption keys (KEKs), randomly generated by parquet key management tools. Can be 128, 192 or 256 bits.  
**Default value:** `128`

---

**Property:** `parquet.hadoop.vectored.io.enabled`  
**Description:** Flag to enable use of the FileSystem Vector IO API on Hadoop releases which support the feature.
If `true` then an attempt will be made to dynamically load the relevant classes; 
if not found then the library will use the classic non-vectored reads: it is safe to enable this option on older releases.  
**Default value:** `true`

---

**JVM system property:** `parquet.hadoop.vectored.io.threads`

**Description:** Maximum number of workers in the default shared vectored-read pool. Set a positive integer
with `-Dparquet.hadoop.vectored.io.threads=N` before the first vectored read; this is
read once per JVM, not from the Hadoop configuration. Invalid values fail initialization.
Readers without a caller-supplied executor share this limit. Waiting for a worker, submitting the read, and waiting
for its results share the same 300-second deadline. If admission times out, the read
fails before submitting filesystem work and the reader retains its stream.

A worker remains occupied until submission returns, the caller transfers or abandons
the buffers, and any failure cleanup closes the stream. A backend that ignores
interruption therefore retains capacity; repeated timeouts cannot create workers
beyond the configured limit. If all workers are blocked, further vectored reads time
out waiting for capacity. Idle workers expire after 60 seconds. This limit does not
bound threads created by the filesystem or total buffer memory.

**Default value:** `64`

Applications can supply their own executor through `ParquetReadOptions` (including
`HadoopReadOptions`) or `ParquetReader.Builder.withVectoredReadExecutor` instead of
using the default pool:

```java
ExecutorService ioPool = Executors.newFixedThreadPool(8);
VectoredReadExecutor vectoredReads = new VectoredReadExecutor(ioPool, 8);
ParquetReadOptions options = ParquetReadOptions.builder()
    .withVectoredReadExecutor(vectoredReads)
    .build();
```

Reuse the same `VectoredReadExecutor` across readers to share its admission limit.
Copies of the read options retain that same instance. The limit bounds accepted
vectored operations, including queued work and failure cleanup, independently of
other tasks submitted to the underlying executor. A supplied executor bypasses the
JVM default and its system property; passing `null` restores the default.

The application owns the supplied executor: Parquet never shuts it down, including
when a reader closes or fails. Its `execute` method must return promptly, run tasks asynchronously, and either accept
them for execution or reject them with an exception, without silently dropping
tasks. Inline execution (including `CallerRunsPolicy`) is rejected before filesystem
submission. Reading threads must not occupy all of the supplied pool's workers
while waiting for vectored reads on that same pool. After readers finish, use an
orderly shutdown that drains accepted tasks; `shutdownNow()` or cancelling queued
tasks can prevent deferred cleanup. Closing a failed reader does not imply that
an interruption-ignoring backend or its cleanup has finished.

---

**Property:** `parquet.column.statistics.enabled`  
**Description:** Whether to enable column statistics collection.
If `true`, statistics will be collected for all columns unless explicitly disabled for specific columns.
If `false`, statistics will be disabled for all columns regardless of column-specific settings.
It is possible to enable or disable statistics for specific columns by appending `#` followed by the column path.  
**Default value:** `true`  
**Example:**
```java
// Enable statistics for all columns
conf.set("parquet.column.statistics.enabled", true);
// Disable statistics for 'column.path'
conf.set("parquet.column.statistics.enabled#column.path", false);
// The final configuration will be: Enable statistics for all columns except 'column.path'
```

---

**Property:** `parquet.size.statistics.enabled`  
**Description:** Whether to enable size statistics collection.  
If `true`, size statistics will be collected for all columns unless explicitly disabled for specific columns.
If `false`, size statistics will be disabled for all columns regardless of column-specific settings.
It is possible to enable or disable size statistics for specific columns by appending `#` followed by the column path.  
**Default value:** `true`  
**Example:**
```java
// Enable size statistics for all columns
conf.set("parquet.size.statistics.enabled", true);
// Disable size statistics for 'column.path'
conf.set("parquet.size.statistics.enabled#column.path", false);
// The final configuration will be: Enable size statistics for all columns except 'column.path'
```
