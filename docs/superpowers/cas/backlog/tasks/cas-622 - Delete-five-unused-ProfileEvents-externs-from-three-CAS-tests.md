---
id: CAS-622
title: Delete five unused ProfileEvents externs from three CAS tests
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
ordinal: 727000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Three test files declare events they never read: `CASGCReadAheadHit` and `CASGCReadAheadMiss` in `gtest_cas_gc_key_reader.cpp`, `CASHotKeyQueueWaitMicroseconds` and `CASHotKeyReadStarts` in `gtest_cas_hot_keys.cpp`, and `CASRefRecoveryRestarts` in `gtest_cas_ref_wedge_every_attempt.cpp`. Delete the five `extern const Event` lines. Example: `CASRefRecoveryRestarts` occurs once in `gtest_cas_ref_wedge_every_attempt.cpp`, in its declaration.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The diff deletes exactly these five declaration lines and nothing else: `gtest_cas_gc_key_reader.cpp` `CASGCReadAheadHit`, `CASGCReadAheadMiss`; `gtest_cas_hot_keys.cpp` `CASHotKeyQueueWaitMicroseconds`, `CASHotKeyReadStarts`; `gtest_cas_ref_wedge_every_attempt.cpp` `CASRefRecoveryRestarts`.
- [ ] #2 `unit_tests_dbms` builds.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
