---
id: CAS-623
title: Delete 31 unused extern declarations from 20 CAS test files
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
type: chore
ordinal: 728000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
20 CAS test files declare error codes or settings that they never use. Example: `gtest_cas_gc_resume.cpp` declares `ABORTED` in `namespace DB::ErrorCodes` and never reads it, so the whole block goes. `gtest_cas_writebuffer_s3.cpp` has 11 such declarations (seven settings, `allow_native_copy` and three error codes). Delete the 31 declarations and the seven blocks they empty. Three files that other tasks edit (`gtest_cas_part_write.cpp`, `gtest_cas_ref_chunked_flush.cpp`, `gtest_cas_ref_recovery_cas_walk.cpp`) are not part of this task.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The diff deletes exactly these `(file, namespace, name)` declarations, the seven emptied blocks with their braces, and the adjacent blank lines the spec names, and changes nothing else (includes included). `ErrorCodes` in `T/`: `gtest_cas_blob_intent_generation.cpp` `INVALID_STATE`; `gtest_cas_bootstrap_ordering.cpp` `CORRUPTED_DATA`; `gtest_cas_forget.cpp` `INVALID_STATE`; `gtest_cas_format.cpp` `LOGICAL_ERROR`; `gtest_cas_gc_frontier_gate.cpp` `CANNOT_SCHEDULE_TASK`; `gtest_cas_gc_leak.cpp` `FILE_DOESNT_EXIST`; `gtest_cas_gc_resume.cpp` `ABORTED`; `gtest_cas_gc_shard_incarnation.cpp` `ABORTED`; `gtest_cas_gc_state_format.cpp` `UNKNOWN_FORMAT_VERSION`; `gtest_cas_lifecycle_snapshot.cpp` `INVALID_STATE`; `gtest_cas_ns_file_incarnation.cpp` `CORRUPTED_DATA`; `gtest_cas_part_folder_access.cpp` `BAD_ARGUMENTS`; `gtest_cas_record_stream_format.cpp` `LOGICAL_ERROR`; `gtest_cas_recovery_streaming.cpp` `S3_ERROR`; `gtest_cas_ref_contiguous_alloc.cpp` `UNKNOWN_FORMAT_VERSION`; `gtest_cas_ref_snapshot_publish_ordering.cpp` `NETWORK_ERROR`; `gtest_cas_ref_writer.cpp` `INVALID_STATE`, `QUERY_WAS_CANCELLED`; `gtest_cas_sentinel_probe.cpp` `S3_ERROR`. `DB::ContentAddressedSetting` in `T/gtest_cas_settings.cpp`: `gc_meta_pool_size`. `src/IO/tests/gtest_cas_writebuffer_s3.cpp`: `Setting` `s3_check_objects_after_upload`, `s3_max_single_part_upload_size`, `s3_max_upload_part_size`, `s3_min_upload_part_size`, `s3_strict_upload_part_size`, `s3_upload_part_size_multiply_factor`, `s3_upload_part_size_multiply_parts_count_threshold`; `S3RequestSetting` `allow_native_copy`; `ErrorCodes` `LOGICAL_ERROR`, `S3_ERROR`, `NOT_IMPLEMENTED`. Emptied blocks (deleted whole): the `DB::ErrorCodes` blocks of `gtest_cas_forget.cpp`, `gtest_cas_gc_resume.cpp`, `gtest_cas_gc_shard_incarnation.cpp`, `gtest_cas_lifecycle_snapshot.cpp`, `gtest_cas_ref_snapshot_publish_ordering.cpp`, and the `S3RequestSetting` and `ErrorCodes` blocks of `gtest_cas_writebuffer_s3.cpp` (each with the blank line immediately preceding it; the blank line before the closing brace of `namespace DB` stays).
- [ ] #2 `unit_tests_dbms` builds with S3 enabled.
- [ ] #3 The CAS unit gate passes. Out of scope: `gtest_cas_part_write.cpp`, `gtest_cas_ref_chunked_flush.cpp`, `gtest_cas_ref_recovery_cas_walk.cpp`, `gtest_disk_object_storage.cpp`.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
