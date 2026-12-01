---
id: CAS-611
title: Remove plan tags from comments in ten shared and CAS product files
status: To Do
assignee: []
created_date: '2026-12-01 04:06'
updated_date: '2026-12-01 04:46'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
  - 'stab-20261201:skipped'
dependencies: []
priority: low
type: chore
ordinal: 716000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Comments in ten files cite tags no reader can open. Examples: `src/IO/S3Defines.h` has `(B118)`, `ContentAddressedMetadataStorage.cpp` has `(Task 9, spec §1 [B3])`. Delete each tag and keep the reason. In the same blocks, correct four S3 comments that say only a CAS client raises the Expect threshold (a disk setting can too; the client adds `Expect: 100-continue` when the measured body size reaches a positive threshold), and the empty-proof comments. Those say the `_pool_meta` probe shows the pool is empty, uses a `HEAD`, throws code 668 for every failure, or counts backend probes. The helper is entered after a `Probe` is admitted on a `Live` pool and the listing is empty; without a test override it allows one uncached backend probe of `<pool-prefix>/_pool_meta` (a `GET` on native S3; the emulated path checks the container before reading the key); `Present` lets the listing stand; `KeyAbsent` and `ContainerAbsent` throw `INVALID_STATE`; `AccessDenied` and `Indeterminate` throw `NETWORK_ERROR`; the test counter counts entries to the helper. The change touches comments only.
  The 18 blocks, as file, neighboring symbol and first old line:
  1. `src/IO/S3Defines.h`, above `DEFAULT_EXPECT_CONTINUE_MIN_BYTES`: `/// Gate for the `Expect: 100-continue` negotiation on a conditional write` (6 lines).
  2. `src/IO/S3/PocoHTTPClient.h`, above `expect_continue_min_bytes`: `/// Conditional PUT (If-None-Match / If-Match) bodies >= this negotiate` (3 lines).
  3. `src/IO/S3/PocoHTTPClient.cpp`, before `bool conditional_write = false;`: `/// A conditional write (`If-None-Match` / `If-Match`) that loses its precondition can waste` (15 lines).
  4. `src/IO/S3/tests/gtest_aws_s3_client.cpp`, test `ExpectContinueOnlyWhenThresholdPositive`: `/// RExpect: `Expect: 100-continue` (B118) is scoped` (5 lines).
  5. `src/Disks/DiskObjectStorage/DiskObjectStorage.h`, `supportZeroCopyReplication`: `/// A content-addressed pool deduplicates blobs across parts` (3 lines).
  6. `src/Disks/DiskObjectStorage/DiskObjectStorage.cpp`, above `ca_blob_view`: `/// Content-addressed reads: in-manifest bytes come from memory` (5 lines).
  7. `ContentAddressedMetadataStorage.h`, above `emptyProofProbeCountForTest`: `/// Test seams for the EMPTY-PROOF RULE (Task 9, spec §1 [B3]).` (the first four lines and the last line of the comment).
  8. `ContentAddressedMetadataStorage.h`, `confirmPoolIdentityForEmptyEnumeration`: `/// EMPTY-PROOF RULE (rev.7 spec §1 [B3]): called by` (13 lines).
  9. `ContentAddressedMetadataStorage.h`, above `empty_proof_probe_count_for_test`: `/// Backing state for the EMPTY-PROOF RULE `*ForTest` seams (Task 9)` (3 lines).
  10. `ContentAddressedMetadataStorage.cpp`, lifecycle table, entry `Probe`: `EMPTY-PROOF RULE (Task 9, spec §1 [B3]): on a NON-terminal` (that line and two later lines of the entry).
  11. `ContentAddressedMetadataStorage.cpp`, lifecycle table, `confirmPoolIdentityForEmptyEnumeration is a post-gate helper too`: `(the EMPTY-PROOF RULE, Task 9):`.
  12. `ContentAddressedMetadataStorage.cpp`, first comment in `confirmPoolIdentityForEmptyEnumeration`: `/// EMPTY-PROOF RULE (rev.7 spec §1 [B3]). Reached ONLY when` (7 lines).
  13. `ContentAddressedMetadataStorage.cpp`, `case Cas::ProbeOutcome::Present:` in the same function: `/// The pool identity is authoritatively present -- the empty listing is the truth.`
  14. `ContentAddressedMetadataStorage.cpp`, `listDirectory`, case `DirShape::TableDir`: `/// EMPTY-PROOF RULE (Task 9, spec §1 [B3]): an empty table root is exactly what a`.
  15. `ContentAddressedMetadataStorage.cpp`, `listDirectory`, case `DirShape::DetachedContainer`: `/// EMPTY-PROOF RULE (Task 9, spec §1 [B3]): same for an empty detached container root.`
  16. `ContentAddressedTransaction.cpp`, above `result_slots`: `/// runner and the drain guard so it OUTLIVES them` (3 lines).
  17. `ContentAddressedTransaction.cpp`, above `SCOPE_EXIT_SAFE({ ThreadPoolCallbackRunnerLocal<void>::waitForAllToFinish(handles); })`: `/// `waitForAllToFinish` only waits (never throws), so it is safe on the unwinding path (the B90` (2 lines).
  18. `src/Interpreters/ContentAddressedGarbageCollectionLog.h`, field `manifests_deleted`: the trailing comment `/// owner-removed manifest bodies deleted (B11 — distinct from blob deletes)`; the declaration stays.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The commit diff touches exactly the 18 comment blocks listed in the task description (file, neighboring symbol, old first line).
- [ ] #2 `git diff` shows only comment lines, and `unit_tests_dbms` and `clickhouse` build.
- [ ] #3 Each edited comment still states its reason.
- [ ] #4 The empty-proof comments name `INVALID_STATE` and `NETWORK_ERROR` for the two outcome groups, say `Present` shows that `_pool_meta` exists and not that the pool is empty, and describe the counter as counting entries to the helper.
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
Split from CAS-130.

2026-12-01: implemented in the stabilization batch 5 and removed at the final code review: after two spec rounds and a plan review, several of the eighteen replacement comments were still imprecise (the empty-root probe: `store` can throw, admission can prevent the backend call, the test override replaces it; the read pipeline: fetched namespace-file bytes are served from memory too; the `Expect` gate: a throwing size probe leaves the request path). Next attempt: tag removal only, with no rewriting of the claims, or one block per commit. Review: tmp/stab/batch-05/final/FINAL-REVIEW-sol.md.
<!-- SECTION:NOTES:END -->
