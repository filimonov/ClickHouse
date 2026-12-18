---
id: CAS-45
title: >-
  Make `repointRef` refuse a key that does not resolve instead of counting it as
  a repoint
status: Done
assignee: []
created_date: '2026-07-15'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-4
dependencies: []
references:
  - CA/Parts/PartFolderAccess.cpp
priority: low
type: chore
ordinal: 55000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`CachedPartFolderAccess::repointRef` increments `CASRefRepoint` and logs a repoint even when `resolve(key)` returned
nullopt (`CA/Parts/PartFolderAccess.cpp:527,545`). Unreachable today, so the counter is not wrong in practice.
An explicit precondition makes the contract visible. It must be a `LOGICAL_ERROR` only if truly unreachable, with a
death test; otherwise count it as a publish, not a repoint.

Provenance: BACKLOG/gc.md [repointRef non-resolving-key audit gap]; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6. Revisit together with the delete_tmp repoint elision (audit F2).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The unresolved branch is either an asserted precondition with a death test or no longer counted as a repoint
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
First recorded: 2026-07-15 (6e02e1f77e3, by 'repointRef non-resolving-key audit gap')

2026-10-22: subsumed by CAS-409 (required expected manifest removes the unresolved branch). On `feature/cas-disk-transactions` @ 7a16106160c the branch is still present (`PartFolderAccess.cpp:709-717`, warning level) and still unreachable from production.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: Parts/PartFolderAccess.cpp:727-728: a key that does not resolve (or resolves to another manifest) throws throwCasOwnershipConflict before the CASRefRepoint increment at :741; task note says CAS-409 subsumes it. Changes: none. Pointers stale: PartFolderAccess.cpp:527,545 now around :727-741. Would settle it: confirm this function is the renamed repointRef and that a gtest covers the unresolved-key throw.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the guarded primitive shipped on 26.8 and is on intent HEAD, while 26.6 still publishes and counts an unresolved ref.
Size: XS -> S (label updated). Estimate: 2–4 h on 26.6.
Assessment: size XS -> S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Close the 26.8 and generation-4 scope and leave only the narrow 26.6 accounting fix if that line is still maintained.
Finding: 26.8 and intent HEAD refuse a missing owner. 26.6 can publish it and still increment CASRefRepoint.
Remaining work: 26.6 still falls through after an absent resolve, calls `publishEntries` with `allow_repoint`, increments the event and logs a create-shaped warning (`CA/Parts/PartFolderAccess.cpp:508,527–563` on `3876398b609`). Its sole production caller resolved an earlier view (:347 and :388 of `CA/ContentAddressedTransaction.cpp` on that ref), so this is not a normal create path, but the earlier check alone does not prove the later binding still exists.
Links: CAS-409 delivered the exact API under CAS-346 on 26.8. CAS-83 already bypasses ordinary removal rename on both lines, so the historical F2 `delete_tmp_*` measurement is no longer the baseline for this task. CAS-15 overlaps the staged rewrite path.
Owner questions: 1. For 26.6, should this be closed with the newer lines, fixed as accounting only, or changed to require exact-owner refusal as on 26.8?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-45
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A repoint is counted and logged as a create (accounting only).
Exposure: Standalone edits to committed parts.
Fix: 2-4 h.
Effect on this task: This task's remaining scope is the 26.6 accounting fix only: candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
