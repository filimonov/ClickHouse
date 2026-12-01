---
id: CAS-620
title: 'Fix test comments that name deleted files, plan tags and unbuilt wiring'
status: To Do
assignee: []
created_date: '2026-12-01 05:26'
labels:
  - 'area:testing'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-7'
dependencies: []
priority: low
type: docs
ordinal: 725000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Test comments name `CasBlobRef.h`, `gtest_cas_gc_formats.cpp`, `gtest_cas_ref_namespace_id.cpp`, `gtest_cas_manifest_codec.cpp`, `CasRefStateMachine.cpp`, `CasInMemoryBackend.cpp`, `ContentAddressedWriteBuffers.h` and `CASStagingSweeper.h`, and none exists. `gtest_cas_s3_staging.cpp` also labels three comments "Task 4/6 of the S3-native staging plan" and says the wiring "lands in later tasks" and that no test enables S3 mode; the file sets `staging_backend` to `s3` and tests commit, reads and abort. Replace the twelve comments with the spec's text.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Exactly these twelve sites change, and nothing else in the diff. `gtest_cas_blob_digest.cpp` above `ShardOfViaPoolMetaConstructedCodecMatchesOldBlobShard` (old first line "The same gate, but via `Cas::codecFor`"); `gtest_cas_gc_state_format.cpp` banner (old "field round-trips (migrated from"); `gtest_cas_layout.cpp` the whole comment above `RefCkptKeyRoundTripsAndRejectsEverythingElse` (old first line "Stage A task 5"); `gtest_cas_part_manifest_format.cpp` in the sample builder (old "Set LAST, after all other fields"); `gtest_cas_ref_statemachine.cpp` (a) "Small builders", (b) above `buildRemovalTxnForTest` (old "The spec's own construction"), (c) in `AddPrecommitAllowsDifferentManifestsRacingForSameName` (old "Two builds racing"); `gtest_cas_requests.cpp` in the `onWriteCommitted("k", ...)` test (old "`InMemoryBackend::applyWrite` (CasInMemoryBackend.cpp)"); `gtest_cas_s3_staging.cpp` (a) above `FakeStagingSink` (old "A fake object-store sink for Task 4"), (b) above `ContentWriteBufferS3ModeStreamsToSinkAndFinalizes` (old "Task 4 of the S3-native staging plan"), (c) the banner before `makeS3StagingMetadataStorageForTest` (old "Task 6 of the S3-native staging plan"), (d) above `RemovesOnlyObjectsUnderGivenMountPrefix` (old "(c) `sweepOwnMountStaging` removes only objects").
- [ ] #2 The four baseline-RED greps of the spec print nothing afterwards.
- [ ] #3 `unit_tests_dbms` builds. Out of scope: the `B189` tag, the `Task 6 branch` wording and the dated fix comment in `gtest_cas_s3_staging.cpp`.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
