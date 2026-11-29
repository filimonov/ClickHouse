---
id: CAS-33.1
title: "Find why unmatched removals leave blobs retained"
status: To Do
assignee: []
created_date: '2026-07-25'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:fsck'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasBlobInDegree.cpp
  - src/Common/ProfileEvents.cpp
parent_task_id: CAS-33
priority: low
type: research
ordinal: 41000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A stale reference can keep an unused blob in storage. The cause of the observed mismatch is unknown.

**Why.** A run retained 56 blobs for more than 1000 rounds.

**Goal.** Reproduce the ordering or rule it out with evidence.

**Details.**
- 56 blobs (104,755 bytes) are fsck-unreferenced while GC keeps in-degree 1, flat across 1000+ rounds (2026-07-25).
- An unmatched `-1` (owning manifest gone) is a per-key no-op by design and is counted by `CASGCUnmatchedRemoveDeltas` (`CA/Gc/CasBlobInDegree.cpp:652`).
- Safety holds (debris, not loss).
- Open: why the `-1` arrives unmatched.
- One traced case is a 43 ms `tmp-fetch_*` publish/drop whose `+1` folded ~3 min later (unverified fold-order-inversion hypothesis).
- Needs a targeted repro, not more log reading.
- Provenance: BACKLOG/gc.md#fsck-gc-indegree-disagreement-2026-07-25; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A deterministic test reproduces an unmatched `-1` followed by a retained `+1`, or the hypothesis is refuted with evidence
- [ ] #2 If reproduced, a fix proposal names the ordering that must hold between the `+1` and `-1` folds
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
First recorded: 2026-07-25 (51455d6b521, by 'fsck-gc-indegree-disagreement-2026-07-25')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: CASGCUnmatchedRemoveDeltas still incremented at Gc/CasBlobInDegree.cpp:937; task is an open repro request. Changes: none. Pointers stale: CasBlobInDegree.cpp:652 moved to :937. Would settle it: whether the in-degree model changes of the blob-intents branch still produce an unmatched -1 (no repro attempted).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 10–16 h.
Assessment: size M, estimate 10–16 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Run an exact-source replay fixture to distinguish an adopted inversion from a missing activation or a misleading event trace.
Finding: The reducer preserves exact-source order. Staged events and unmatched counts do not establish an adopted inversion.
Remaining work: Add a production-path deterministic fixture using the prepare/confirm/promote/drop path from src/Disks/tests/gtest_cas_gc_round_interleave.cpp:504–543 and the clamp/coverage assertions from src/Disks/tests/gtest_cas_gc_fold.cpp:445–475. Run a same-life add/drop between cuts, across a clamp and an epoch transition, and with a live sibling that shares the blob.
Links: Child of CAS-33. Related to CAS-33.2 only if a late request crosses a terminal cut. CAS-504 addresses a different source under cross-life skew. No code prerequisite found.
Owner questions: 1. If this reproduces only on 26.6, should the fix target that release or should the task close with a release-scoped finding?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-33.1
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: Fsck calls some bodies unreferenced while GC retains edges (retention, no loss).
Exposure: Not reproduced yet.
Fix: Research; no fix.
Effect on this task: A 26.6-only result would close as a release-scoped finding; the research continues.
---
<!-- COMMENTS:END -->
