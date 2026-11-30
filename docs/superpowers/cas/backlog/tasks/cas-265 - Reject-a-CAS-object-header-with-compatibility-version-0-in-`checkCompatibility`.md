---
id: CAS-265
title: Reject CAS compatibility version zero
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-30 21:59'
labels:
  - 'user-impact:low'
  - 'area:formats'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasFormat.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasPoolMetaFormat.cpp
documentation:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/README.md
priority: low
type: chore
ordinal: 330000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Malformed CAS objects can carry a nonexistent compatibility version.

**Example.** `checkCompatibility` accepts version `0`.

**Goal.** Reject versions below each format family’s first generation.

**Details.**
- `Formats/CasFormat.cpp:106-114` checks the upper ceiling only. The pool metadata has its own validation.
- Historical context (corrected above where needed): `checkCompatibility` (`CA/Formats/CasFormat.cpp:72-78`) throws `UNKNOWN_FORMAT_VERSION` only above `G_BUILD`. Since the
generation reset (decision-3) every class starts at the shared `{1, 1}` baseline (`CasFormat.cpp:28`, `changePoints`), so the
only below-birth version today is 0. `decodePoolMeta` already refuses it (`CA/Formats/CasPoolMetaFormat.cpp:102-106`); the
other decoders accept it.
When a class first gets its own change array, the same check must refuse a version below that class's first generation.
Behavior-only: it rejects headers no build writes, so the frozen format is untouched (decision-4).

Provenance: BACKLOG/formats-and-storage.md#cas-format-version-floor, narrowed after the generation reset. Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every decoder refuses a `v = 0` header as `CORRUPTED_DATA`, checked centrally, with one gtest per format family
- [ ] #2 The check reads the floor from `changePoints(id).front()` so a later per-class array is covered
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
First recorded: 2026-08-04 (5345f6b693b, by 'cas-format-version-floor')

2026-12-01, stabilization batch 2: dropped at the spec review. A central version floor changes what cas-fsck does with a gc/state of version 0: today it decodes, requireGenerationFourGcState throws inside the catch at CA/Tools/CasFsck.cpp:735-741 and fsck reports an unread snapshot and finishes; with the floor decodeGcState throws before that catch and fsck stops with an exception. Pool meta also loses its 'recreate the pool' hint. Which error code to use (the task says CORRUPTED_DATA, pool open returns UNKNOWN_FORMAT_VERSION today) is the owner's decision. Evidence: tmp/stab/batch-02/SPEC-REVIEW-r1-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasFormat.cpp:106-113 checkCompatibility throws only above currentReadCeiling. Changes: none. Pointers stale: CasFormat.cpp:72-78 is now :106-113.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 3–5 h + gates.
Assessment: size XS -> S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add a format-aware lower bound to the shared reader gate and keep the pool's generation policy separate.
Finding: Three readers need a birth floor. Pool meta already rejects zero, and the generation-four intent matches exact bytes.
Remaining work: Give `checkCompatibility` a `FormatId` and test the first change point's `generation`. Use `CORRUPTED_DATA` below birth, with the type, observed value and floor. Keep the existing future-version exception and explanation. Update the three real parser entry points and remove the redundant pool-meta header rule, including its obsolete recreate advice.
Links: CAS-416 landed the shared ceiling and does not need to be reopened. No strict dependency or duplicate. CAS-266 works on the same reader files and can land independently.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-265
---
<!-- COMMENTS:END -->
