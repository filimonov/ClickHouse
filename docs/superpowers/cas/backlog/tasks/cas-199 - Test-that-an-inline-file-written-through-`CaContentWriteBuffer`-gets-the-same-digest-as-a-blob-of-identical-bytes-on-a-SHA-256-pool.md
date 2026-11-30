---
id: CAS-199
title: Test matching inline and blob digests on SHA-256 pools
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-30 22:53'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:write-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - src/Disks/tests/gtest_cas_pluggable_hash.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
priority: low
type: task
ordinal: 256000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Test matching digests for inline files and blobs.

**Why.** The current SHA-256 test computes the inline hash itself instead of using the complete write path.

**Goal.** Compare both placements after a real transaction commits.

**Details.**
- `CASPluggableHash.Sha256BuildWritesFullWidthDigestAndInlineEqualsBlob` (`T/gtest_cas_pluggable_hash.cpp:486`) compares the inline-candidate formula with the blob formula at the Core level only;
  its comment (`:483`) defers the wiring.
  No test pushes a real part's small file (for example `checksums.txt`) through `CaContentWriteBuffer` (`CA/ContentAddressedTransaction.h:309`) and compares the manifest digest.
  A truncated or differently-scoped digest on the write path would address a different blob and break dedup between inline and blob copies.

- Provenance: BACKLOG/testing-and-ci.md [pool-hash-consistency];
  verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest writes the same bytes once as an inline file and once as a blob through `CaContentWriteBuffer` on a SHA-256 pool and gets equal 32-byte `file_hash` values in the manifest
- [ ] #2 The test fails if the write path truncates the digest to 16 bytes
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
First recorded: 2026-09-26 (5245fbc7a76, by 'pool-hash-consistency')

2026-12-01, stabilization batch 3: not taken as a small fix. The proposed test cannot see the inline digest: the manifest encoder writes only the inline path, placement, size and bytes, and the decoder fills the ref only for Blob, so getRelinkOffer returns no inline digest to compare; rehashing the decoded bytes would pass even with the inline truncation the test is meant to catch (CA/ContentAddressedTransaction.cpp:1184,1205; CA/Formats/CasPartManifestFormat.cpp:47,269,303). The task needs a different observation point first. Evidence: tmp/stab/batch-03/SPEC-REVIEW-r1-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Disks/tests/gtest_cas_pluggable_hash.cpp:487-532: Sha256BuildWritesFullWidthDigestAndInlineEqualsBlob still computes the inline hash directly (:509) and stages entries by hand; CaContentWriteBuffer is used only in the Xxh3/CityHash local-mode tests (:263, :299), not for an inline-vs-blob sha256 comparison.. Changes: label quick-win. Pointers stale: test at :487, not :486; comment :481 not :483..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 2.5–4.5 h + CI.
Assessment: size S, estimate 2.5–4.5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add one wiring regression that compares both placements in the committed manifest.
Finding: SHA-256 fixture copies the same hash formula; pin both placed entries after a real transaction commit.
Remaining work: Add `CASPluggableHash.Sha256TransactionPreservesInlineAndBlobDigest`. Model startup and the UUID/tmp-part write/rename/commit sequence on `src/Disks/tests/gtest_cas_parallel_commit.cpp:167–209,250–263`. Set `ContentAddressedSetting::blob_hash` to `sha256` and revalidate the test settings before startup (`CA/ContentAddressedSettings.cpp:317`; `src/Disks/tests/cas_test_helpers.h:346–359`).
Links: No prerequisite or known unblock. CAS-200 overlaps on the fixture's directory lifetime and can proceed independently.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-199
---
<!-- COMMENTS:END -->
