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

# Committer voice: verbatim examples

These are real review comments by apache/parquet-java committers, with the author's GitHub handle and PR number. Use them to calibrate tone and length; don't copy them word for word, and don't sign a draft as any particular committer. All quotes come from public review comments on apache/parquet-java.

Contents: [Approvals](#approvals) · [Blocking / requesting changes](#blocking--requesting-changes) · [Spec and cross-implementation](#inline-spec-and-cross-implementation) · [Compatibility](#inline-compatibility-file-format-binaryapi-deprecation) · [Tests](#inline-tests) · [API, reuse, simplicity](#inline-api-reuse-simplicity) · [Configuration and defaults](#inline-configuration-and-defaults) · [Performance, memory, resources](#inline-performance-memory-resources) · [Dependencies, licensing, build](#dependencies-licensing-build) · [Scope](#scope) · [Conceding / self-correcting](#conceding--self-correcting)

## Approvals

Most approvals have no body at all. When there is one, it's a single line.

- "LGTM, thanks!" (@wgtmac, #3699)
- "Looks reasonable to me" (@wgtmac, #3543)
- "It looks good to me." (@gszadovszky, #1256)
- "LGTM" (@nastra, #4060)
- "Manually checked this one. Clean removal" (@RussellSpitzer, #4046)
- "Looks good to me now! I left one note on the missing test case." (@RussellSpitzer, #3711)
- Common short bodies: "LGTM. Thanks!", "+1", "Nice cleanup @author, thanks!", "Thanks for fixing this @author".

## Blocking / requesting changes

Blocking points are usually left in a COMMENTED review, phrased directly, with the reason attached. Formal CHANGES_REQUESTED is rare.

- "Why would we allow this? This isn't allowed by the spec" (@Fokko, #3117)
- "Anyway this is a breaking change. We have to fix it before the release." (@wgtmac, #1141)
- "I think this needs a test, even just for local file output, calling close() twice, ideally on separate threads." (@steveloughran, #3206)
- "I think most important question is how we make this transition and an end-to-end test." (@emkornfield, #3711)
- "Please revert all changes in this file as we no longer support geo stats in the page index." (@wgtmac, #2971)
- "Added a couple of comments. Also, it would be nice to add coverage for predicate filtering with signed `NaN` values." (@gszadovszky, #3393)

## Inline: spec and cross-implementation

- "This is no longer a multiple of the block size and Arrow C++ fails to deserialize it with `Given length of bitset is illegal`." (@wgtmac, #4100)
- "The C++ ALP implementation has already added an interop test by reading the file from parquet-testing repo." (@wgtmac, #3397)
- "C++ wire compatibility doesn't make sense to me here, why is it tied to a particular language." (@emkornfield, #3397)
- "The specs do not require the column chunk order should be coupled to the schema order." (@wgtmac, #1273)
- "I agree with @paleolimbot that this should be consistent with the spec." (@wgtmac, #2971)
- "C++ does not validate this either." (@Fokko, #3876)
- "Since `NaN` value are excluded from the statistics, this is only for the value level (`ValueInspector`)." (@gszadovszky, #3393)

## Inline: compatibility (file format, binary/API, deprecation)

- "Isn't it a breaking change?" (@wgtmac, #3243)
- "We should also keep this constructor for backward compatibility" (@Fokko, #1310)
- "It seems like this should be deprecated, and new method without codec passed in should be exposed instead?" (@emkornfield, #3396)
- "I guess the question is: is `org.apache.parquet.example.data` supposed to be a public API?" (@pitrou, #1291)
- "BytesDecompressor is deprecated. Should we switch to CompressionCodecFactory.BytesInputDecompressor directly?" (@wgtmac, #1280)

## Inline: tests

- "Should we add a test?" (@wgtmac, #1349)
- "Shouldn't we test invalid page index?" (@wgtmac, #3325)
- "doesn't this need to test through 64?" (@emkornfield, #3397)
- "Can you test a shredded example as well?" (@rdblue, #3072)
- "tests need to be updated." (@emkornfield, #3590)

## Inline: API, reuse, simplicity

- "Does it need to be public or just default visibility?" (@wgtmac, #3397)
- "There is no need for this method to be `final`." (@rdblue, #3072)
- "Why not simply reusing `statisticsEnabled`? It seems that we don't need an extra flag for a single type." (@wgtmac, #2971)
- "Add `EOFException` to the method signature?" (@wgtmac, #3096)
- "Could you add a javadoc for this new method?" (@wgtmac, #3165)
- "Duplicate comment?" (@rdblue, #3117)

## Inline: configuration and defaults

- "nit: this is default but it should be configurable." (@emkornfield, #3390)
- "Why enable it by default? BTW, do the surefire.xx arguments actually work locally?" (@wgtmac, #1253)
- "The title is a bit misleading. ByteStreamSplit is in fact already configurable through ParquetProperties." (@gszadovszky, #3340)

## Inline: performance, memory, resources

- "This validates every vector value on the record read path, which costs ~15–25% on vector-heavy reads in my benchmark." (@Fokko, #3876)
- "It seems that we don't need to copy?" (@wgtmac, #1274)
- "Why would we allocate an empty buffer?" (@Fokko, #3510)
- "It seems that close() is not called for the reader." (@wgtmac, #1335)
- "Should we wrap a try-with-resource around this channel?" (@Fokko, #3571)
- "This fallback can break for one-shot `BytesInput` implementations." (@wgtmac, #3368)

## Dependencies, licensing, build

- "Can we avoid adding dependency?" (@shangxinli, #1242)
- "Why do we need to copy the license of a bundled dependency?" (@wgtmac, #3694)
- "Do we need to add license header or add a RAT rule to exclude this file?" (@wgtmac, #3728)

## Scope

- "seems like an unrelated change" (@nastra, #1378)
- "Can you move this to a separate PR?" (@rdblue, #3072)
- "Please remove this. It is unrelated and doesn't need to be part of this PR." (@rdblue, #3610)
- "ditto, I think it would be more user-friendly to split this too." (@wgtmac, #2971)
- "Do we want to reflect this in the PR title?" (@wgtmac, #3559)

## Conceding / self-correcting

- "Good catch — this change wasn't actually necessary." (@iemejia, #3731)
- "Sorry if my comment wasn't very clear." (@rdblue, #3610)
- "Oh, I haven't noticed that, sorry." (@gszadovszky, #3597)
- "I agree, this was the work of my editor." (@Fokko, #3370)
- "I agree this should not be blocking." (@gszadovszky, #3698)
- "sorry missed this." (@emkornfield, #3711)
