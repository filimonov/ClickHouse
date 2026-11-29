---
id: CAS-126
title: "Pace repeated GC failures and identify full storage"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:observability'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-1
dependencies:
  - CAS-46
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcScheduler.cpp
documentation:
  - docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md
priority: low
type: enhancement
ordinal: 164000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failing GC round is retried on the normal schedule, and capacity errors lack a distinct signal.

**Example.** During the 2026-11-11 outage runs, the next scheduled round recovered without intervention.

**Goal.** Pace consecutive failures and make a full or quota-limited target identifiable.

**Details.**
- After a failed round the scheduler waits the plain `interval` and retries forever (`CA/Gc/CasGcScheduler.cpp:303`, catch
after `:390`); the only backoff counts follower ticks (`:377-386`).
  No ProfileEvent separates a full or quota-limited target
from generic instability. Proposed spec stage C adds back-to-back rounds while catching up, which makes an unbounded retry of a failing
round more costly.

- Provenance: BACKLOG/operability-and-introspection.md#disk-error-audit-followups-2026-07-21 (DESIRABLE GC backoff); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Consecutive failed rounds wait with capped exponential backoff, reset on success
- [ ] #2 A distinct ProfileEvent or `cas_gc_log` outcome marks rounds failed by a storage-full or quota error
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

Identifier trace: the earliest docs mention of `interval` is 2026-06-02 (019f825a59a); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-11 defaults review: in every 60-120 s outage run one round failed (Aborted) and the next succeeded unaided; at a 60 s interval the plain retry is harmless. Backoff matters only once rounds run back to back (CAS-29.10). Report: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (worktree ~/workspace/ClickHouse/cas-297-defaults); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Gc/CasGcScheduler.cpp:371-461: consecutive_backoffs only counts follower (lease held elsewhere) ticks and is logged; no failure backoff or storage-full event found by grep. Changes: none. Links: depends on CAS-46 (already stated); 2026-11-11 note: plain retry is harmless until rounds run back to back (CAS-29.10). Pointers stale: CasGcScheduler.cpp:303/377-386/390 moved (backoff counter now :371-461). Would settle it: not checked whether a storage-full ProfileEvent exists under another name.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 12–20 h.
Assessment: size S -> M, estimate 12–20 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: defer: Add failure pacing alongside immediate catch-up, and confirm the storage-capacity signals supported by the deployment backends before wiring the event.
Finding: Round failures wait the plain interval. Request settlement can lose the capacity cause before the scheduler sees it.
Remaining work: Put the failed-round streak and capped monotonic retry deadline in the scheduled worker. Clear the streak on successful leadership work, including a normal deferred round, and return to ordinary cadence when a tick establishes follower status. Gate autonomous catch-up wakes against the failure deadline and preserve STOP, terminal checks, and the independent heartbeat and leadership classification. Keep manual `RUN` synchronous.
Links: Declared dependency CAS-46 addresses the currently one-shot post-commit manifest tail (`CA/Gc/CasGc.cpp:1465–1507`). It should precede pacing of that tail as catch-up work, but neither pacing nor diagnostics needs to modify its deletion protocol.
Owner questions: 1. During failure backoff, should a pool-member decommission wake obey the deadline or bypass it once? Prefer honoring the deadline and retaining the request. 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-126
---
<!-- COMMENTS:END -->
