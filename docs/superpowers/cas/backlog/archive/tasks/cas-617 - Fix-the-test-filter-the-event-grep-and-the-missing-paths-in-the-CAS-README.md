---
id: CAS-617
title: 'Fix the test filter, the event grep and the missing paths in the CAS README'
status: To Do
assignee: []
created_date: '2026-12-01 05:26'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-7'
dependencies: []
priority: low
type: docs
ordinal: 722000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`CA/README.md` says to run `--gtest_filter='Cas*'` and to grep `ProfileEvents.cpp` for `Cas`. Both are case sensitive and the names are `CAS`: the filter matches `CascadeWriteBuffer` and the `Cascades*` query-plan suites, not the CAS suites. The README also cites `utils/cas-gate/generate_cas_suites.sh`, `utils/cas-gate/run_cas_gate_per_suite.sh` and `utils/ca-soak/`, and none exists in this tree. Correct the spellings, delete the two script sentences and the soak bullet.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The observability bullet ends `` `ProfileEvents.cpp` for `CAS`). ``
- [ ] #2 The unit-test bullet is exactly the four-line text of the spec's **Change.**
- [ ] #3 The soak bullet is gone and the `Stateless lanes` bullet is unchanged.
- [ ] #4 `git grep -nE "gtest_filter='Cas|for .Cas.\)|cas-gate|ca-soak" -- src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/README.md` finds nothing.
- [ ] #5 The diff touches that README only.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
