---
id: CAS-86
title: >-
  Free the read-ahead window when the shared recovery walk throws, as the
  sweep's tail walk already does
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:07'
labels:
  - 'area:gc'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-1
dependencies:
  - CAS-358
references:
  - CA/Pool/CasRefProtocol.cpp
  - CA/Gc/CasOrphanManifestSweep.cpp
priority: low
type: bug
ordinal: 121000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`recoverRefTableDetailedFromAuthority` (`CA/Pool/CasRefProtocol.cpp:1042`) hints ref-log ids and discards them only at a seal
(`:1075`, `:1101`). A `CORRUPTED_DATA` or decode throw leaves up to one window pinned, and `planManifestCursorPage` catches
per-namespace throws and keeps the same reader for the rest of the page, so later reads degrade to serial.
Throughput only. The `OutstandingHintGuard` the sweep's own tail walk uses (`CA/Gc/CasOrphanManifestSweep.cpp:305-326`) closes it.

Provenance: BACKLOG/gc.md#gc-condemn-head-read-ahead-pinned-window (sibling paragraph). Verified 2026-09-26 against 59494ebf366 and 0dbbd797792 (no guard on either).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest: a recovery walk that throws mid-window leaves `pending() == 0` on the shared reader
- [ ] #2 A following namespace on the same page reads through the read-ahead with no extra misses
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

Identifier trace: the earliest docs mention of `CORRUPTED_DATA` is 2026-06-03 (87be5558142); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-10-13: absorbed by CAS-358 §5: the sweep's OutstandingHintGuard moves into recoverRefTableDetailedFromAuthority because the fold's seed walk runs on the shared read-ahead reader. Keep open until that lands; AC unchanged.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: Pool/CasRefProtocol.cpp:914-921 discard_hints + SCOPE_EXIT_MEMORY_SAFE discards outstanding ref-log hints on any exit of the recovery walk (the CAS-358 absorption); OutstandingHintGuard no longer exists anywhere in ContentAddressed/; gtest_cas_ref_protocol.cpp:386 asserts reader.pending() == 0. Changes: none. Pointers stale: CasRefProtocol.cpp:1042/1075/1101 and CasOrphanManifestSweep.cpp:305-326 no longer match. Would settle it: not confirmed that the :386 test throws mid-window (AC #1) nor that a following namespace on the same page reads without extra misses (AC #2); not confirmed that the guarded function is the one recov….
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the stable-frontier walk on 26.6 still leaks slots, and the same-page oracle is absent.
Size: S (unchanged). Estimate: 4–7 h + CI.
Assessment: size S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Scope the code fix to 26.6 and retain the same-page regression criterion while either branch still replays owners.
Finding: The guarded walker and throw test are on 26.8. 26.6 still pins slots, and same-page recovery lacks an oracle.
Remaining work: On 26.6, reuse the tail walk's epoch-scoped discard pattern in `recoverRefTableDetailedFromAuthority`. Arm before hint submission, advance the first outstanding key after taking a slot, and discard on epoch exit and unwinding while preserving the original failure. Add a direct `pending() == 0` test in the ref-protocol suite and a two-namespace page test in `gtest_cas_orphan_sweep_requests.cpp`.
Links: CAS-358 stage 2 would remove the page's ref replay and hence this symptom, but it is open and is no prerequisite for the release backport. CAS-87 is the adjacent double-walk issue, with a different fix.
Owner questions: 1. Is 26.6 still accepting throughput-only fixes of this class (backport the guard and regression, or defer until the sweep no longer replays owners)?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-86
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A corrupt namespace wastes read-ahead slots of the orphan sweep (throughput only).
Exposure: Pools with a corrupt namespace.
Fix: 4-7 h, not written.
Effect on this task: The 26.6 code fix is dropped; the same-page regression continues for 26.8.
---
<!-- COMMENTS:END -->
