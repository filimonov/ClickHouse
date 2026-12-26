---
id: CAS-70.5
title: 'Clean up hot-key includes, comments and test declarations'
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:small'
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
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.cpp
  - src/Disks/tests/gtest_cas_ref_catalog.cpp
  - src/Disks/tests/gtest_cas_pool.cpp
parent_task_id: CAS-70
priority: low
type: chore
ordinal: 89000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The hot-key implementation has avoidable include and maintenance noise.

**Why.** Including `CasRequests.h` also brings in `Common/CacheBase.h`.

**Goal.** Narrow the include and correct the listed comments, name and declarations.

**Details.**
- - `R/Backend/CasRequests.h:5` includes `CasHotKeys.h`, which includes `Common/CacheBase.h` (`CasHotKeys.h:4`), into every includer.
- A forward declaration of `CasHotKeys` plus an out-of-line `CasRequests` destructor confines it. - `CASRequestConflictPause`'s description says "no transport fault preceded it" (`src/Common/ProfileEvents.cpp:947`); accurate is "in the same inner write". - The former `kWaitSlice` (`CasHotKeys.cpp:40`) broke the directory's `SCREAMING_SNAKE` constant naming.
- The current code uses `kOwnerStopSlice`; recheck its naming. - The `Leave` guard comment says it "allocates nothing" (`CasHotKeys.cpp:91`); true only under the lock, the log line after it allocates. - Unused externs: `CASHotKeyReadStarts`, `CASRequestReissue` in `gtest_cas_ref_catalog.cpp:2149-2152`; `CASRequestConflictPause` in `gtest_cas_pool.cpp:4684`.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (deferred items 3-6 and 8).
- Verified 2026-09-26 against 59494ebf366.
- The original `kWaitSlice` name has been replaced by `kOwnerStopSlice`; assess the current name before changing it.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `CasRequests.h` no longer pulls `Common/CacheBase.h` transitively
- [ ] #2 The three comment/name fixes and the extern removals are in one commit; the `CAS*` gate is green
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `CasRequests` is 2026-09-03 (d4d06729115); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

Split off: the leave comment in CasHotKeys.cpp and the two unused externs (CASRequestReissue in gtest_cas_ref_catalog.cpp, CASRequestConflictPause in gtest_cas_pool.cpp) are done by the task "Fix the hot-key leave comment and drop two unused test externs". The CASRequestConflictPause description is fixed by the task "Fix the description of the CASRequestConflictPause event". The name kOwnerStopSlice already follows the naming of the directory's constants. Criterion 1 (the CasHotKeys.h include) stays open. Criterion 2 is replaced by: the leave comment, the description and the extern removals are done by those two tasks; no further edit is needed for it. New task: CAS-614.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (88bf598b6685). `CasRequests.h` does not include `CasHotKeys.h` any more. The remaining comment fixes are in CAS-614. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: CasRequests.h:5 still includes CasHotKeys.h which includes Common/CacheBase.h (:4); CasHotKeys.cpp:40 kWaitSlice unchanged; ProfileEvents.cpp:1005 still says 'no transport fault preceded it'. Changes: none. Pointers stale: ProfileEvents.cpp:947 now :1005.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + gate.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Make one hygiene commit and update its extern list to reflect current usage.
Finding: The request header still imports the lane cache. Keep the live catalog extern and scope the counter to the inner write.
Remaining work: Forward-declare `CasHotKeys` in `CasRequests.h`, define `~CasRequests` out of line beside the constructor and include `CasHotKeys.h` explicitly in the implementation and `CasPool.h`. That satisfies the request-header boundary without redesigning the pool or its other caches. Audit compilation for implicit includes and special members.
Links: Child of CAS-70. No prerequisite. CAS-70.2 adds catalog pacing counters and CAS-70.4 changes lane entry. CAS-2 audits metric definitions and consumers. This cleanup fits one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70.5
---
<!-- COMMENTS:END -->
