---
id: CAS-27
title: "Reduce allocations and duplicate-key work in CAS decoding"
status: To Do
assignee: []
created_date: '2026-08-30'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:formats'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasTextFormat.cpp
documentation:
  - docs/superpowers/cas/2026-08-30-cas-decode-optimisation.md
priority: low
type: enhancement
ordinal: 33000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS decoding does extra work for every JSON object.

**Example.** Opening a manifest scans prior key strings to detect duplicates and allocates strings for wide fields.

**Goal.** Measure and reduce decoding cost without weakening duplicate-key checks.

**Details.**
- Reader reuse with `JsonObjectReader::reset` and whole-run `readLineInto` landed in 13e55acdc95 / b55e44595e6 on both branches. Two residuals remained on both branches.
- `JsonObjectReader::nextKey` rejects duplicates using `std::find` over `seen_keys` (`R/Formats/CasTextFormat.cpp:224`; now `CasTextFormat.cpp:223`). Work grows quadratically with keys per row. Every format has a fixed key set enumerated by shared collectors, so a bit per known key may suffice.
- `readString` (`CasTextFormat.h:256`) returns `String` by value and allocates for each wide field. This is not a regression from the wire-key cut. It affects every GC round and manifest open, but the user-visible improvement needs measurement.
- Provenance: `BACKLOG/performance.md#cas-decode-per-row-scratch` (residual sub-issues). Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Duplicate-key rejection uses no string comparison or allocation for known keys; unknown keys in tolerant mode still work
- [ ] #2 A decode benchmark on `cas_run` rows shows the change, and the duplicate-key gtests still fail closed with `CORRUPTED_DATA`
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
First recorded: 2026-08-30 (1b10d70f51a, by 'cas-decode-per-row-scratch')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasTextFormat.cpp:223 std::find over seen_keys; CasTextFormat.h:256 String readString() by value. Changes: none. Pointers stale: CasTextFormat.cpp:224 is now :223.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 12–19 h pilot.
Assessment: size S -> M, estimate 12–19 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: defer: Measure a narrow `cas_run` change before converting shared decoder code, because the historical duplicate scan cost was negligible.
Finding: Both residuals remain. The old scan was 0.17% of decode instructions; run refs still allocate again in parseB.
Remaining work: Pilot `cas_run` rows using IDs from the existing key spellings, dispatched once after JSON decoding. Use a reset-per-object bitset for known IDs and preserve decoded-name duplicate checks for ordinary unknown keys. Include trailer handling and shared token fields. Keep classification exact, including escaped spellings, and retain the critical-key error code, field-order and row validation, and checksum over original bytes.
Links: CAS-266 overlaps duplicate accounting for ordinary unknown keys and owns pre-materialization limits. No hard dependency or known unblock. Keep shared decoder changes outside a stabilization PR until measured.
Owner questions: 1. If the bitset alone stays within measurement noise, retain it under CAS-266 for bounded accounting, or ship only the measured allocation reduction?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-27
---
<!-- COMMENTS:END -->
