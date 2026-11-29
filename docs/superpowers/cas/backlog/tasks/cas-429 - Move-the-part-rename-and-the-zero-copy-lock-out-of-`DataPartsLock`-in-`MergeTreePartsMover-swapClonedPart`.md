---
id: CAS-429
title: Reduce insert stalls while moving parts to CAS
status: To Do
assignee: []
created_date: '2026-11-04 11:34'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:moves'
  - 'area:upstream'
  - perf
  - 'risk:high'
  - 'confidence:solid'
  - 'impact:cost'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
  - 'ga-20261122:major'
dependencies: []
priority: medium
type: upstream
ordinal: 532000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Background part moves can hold a table lock while waiting for storage. Inserts need that lock to commit and can slow down.

**Example.** A 26.6.8 test inserted 200 million rows in 170 s on CAS, versus 87 s on a regular S3 tier.

**Goal.** Keep slow storage and Keeper operations outside the table-wide lock without making part removal or restart unsafe.

**Details.**
- A durable destination rename before locking needs an explicit source-liveness contract. Cleanup after a second lookup alone leaves a restart window; verify concurrent removal before adopting the proposed shape.
- Background moves onto a CAS disk hold the table's `DataPartsLock` across `lockSharedData` (a Keeper round trip under zero-copy) and `renameClonedPart` (on CAS: one durable ref-log append to object storage for `moving/<part>` -> `<part>`). Concurrent insert commits wait on the same lock. Measured on 26.6.8 (https://github.com/Altinity/ClickHouse/issues/2772): 200M rows / 350 parts into a local-first tiered table, insert 170 s on CAS vs 87 s on a regular S3 tier, 150 s summed lock wait. 26.8 is cheaper but not fixed: `swapClonedPart` is byte-identical to 26.6, the rename is now one `moveRefExact` append instead of 26.6's `republishRef` + `dropRefIfPresent`, and it still runs under the lock.
- Fix is upstream code (`src/Storages/MergeTree/MergeTreePartsMover.cpp`), not CAS: a CAS-side async durability for the rename would let the old local copy be cleaned before the ref-log write lands (fail-open on a crash). Upstream master has the same order (lock -> `lockSharedData` -> `renameClonedPart` -> `swapActivePart`), so zero-copy RMT and `plain_rewritable` disks pay the same round trips under the lock. Standalone upstream PR first, then cherry-pick to antalya-26.6 and antalya-26.8. Not part of PR 2704.
- Previously proposed shape, not yet proven safe: run `lockSharedData` and `renameClonedPart` before `lockParts`; under the lock only `getActiveContainingPart` + `swapActivePart`. New case: the part was merged away between the rename and the lock, so the clone now sits under its final name on the destination disk: rename it to `delete_tmp_<name>` and remove it with the `ASK_KEEPER` policy, as the existing `!active_part` branch does for a stale `moving/` clone.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `swapClonedPart` takes `DataPartsLock` only around `getActiveContainingPart` and `swapActivePart`; no disk rename and no Keeper call under it
- [ ] #2 Concurrent removal and restart cannot publish a stale clone or leave a duplicate part; test the rename-to-lock window with a failpoint
- [ ] #3 Integration test: concurrent inserts during moves onto a CAS disk show no `DataPartsLock` wait attributable to the move (compare `ProfileEvents` lock wait with and without moves)
- [ ] #4 Upstream PR opened against ClickHouse/ClickHouse; cherry-picks to antalya-26.6 and antalya-26.8 reference it and https://github.com/Altinity/ClickHouse/issues/2772
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: MergeTreePartsMover.cpp:337 data->lockParts() is taken before lockSharedData (:362) and renameClonedPart (:364): both still run under DataPartsLock. Changes: size unset -> medium (M): reorder plus a merged-away branch, failpoint integration test, upstream PR and two cherry-picks; risk set to high; confidence set to solid; impact:cost; type unset -> upstream: fix lives in upstream src/Storages/MergeTree/MergeTreePartsMover.cpp; priority unset -> medium: task has no priority; measured 170 s vs 87 s insert on tiered CAS (issue 2772), a perf cost with a workaround of not tiering. Size: M. Links: gh search for swapClonedPart found only unrelated PRs (125404 keeps caches on move is open and touches moves: check overlap before opening a PR). Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the contention is real, but cleanup after the second lookup leaves a restart window that requires an explicit source-liveness contract.
Size: M -> L (label updated). Estimate: 5–8 d.
Assessment: size M -> L, estimate 5–8 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Establish how a move retains authority to publish its destination across concurrent removal before taking the durable rename out of the table-wide lock.
Finding: The slow calls remain under the lock. An early final rename needs restart-safe authority across source retirement.
Remaining work: Start with a deterministic three-cut regression: clone ready before final rename, final name durable before index swap, and stale cleanup before restart. Include covered merge/mutation and an uncovered removal such as a partition drop. Establish whether any existing operation contract excludes the latter during the publication window.
Links: CAS-346 delivered exact Move, CAS-417 owns landed-rename ambiguity, CAS-253 owns the S37 restart oracle, and CAS-116 needs a throughput baseline. CAS-414 is a separate generic merge reorder the owner declined.
Owner questions: 1. If an exact source claim needs changes across upstream removal paths, should this card expand to that shared design or narrow to moving only the remote preparation that is safe to move? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-429
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, understood and safe fix).
Workaround: None needed.
Consequences: A part move holds the table lock that inserts need (slow inserts).
Exposure: Tiered tables moving parts to CAS.
Fix: A design question; 5-8 days.
Effect on this task: The 26.6 cherry-pick is dropped; the task continues upstream and for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М13, gate G6: writes survive storage stalls).
What a user meets: Moves inside CAS hold the parts lock (on 26.8: 7 s of waiting instead of 150 s). After a hard restart the disks wait for their leases one after another, about 43 s per disk.
Trigger and evidence: Issue #2772 for the moves.
Workaround today: None recorded.
This task's part: Moves the part rename and the zero-copy lock out of `DataPartsLock` in `MergeTreePartsMover::swapClonedPart` (issue #2772); 5-8 d. Other tasks of the item: CAS-155, CAS-355.
Needs: The work.
---
<!-- COMMENTS:END -->
