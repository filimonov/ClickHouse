---
id: CAS-140
title: "Let fsck finish a complete scan of large pools"
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:fsck'
  - 'area:soak'
  - 'complexity:large'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
  - 'ga-20261122:blocker'
  - 'ga-gate:G4'
milestone: m-7
dependencies:
  - CAS-9
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
  - programs/disks/CommandFsck.cpp
  - utils/ca-soak/soak/run.py
priority: medium
type: feature
ordinal: 182000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker can time out on large pools without giving an overall verdict.

**Example.** One run returned `FSCK_EXIT=159` even after its budget rose from 180 to 600 s.

**Goal.** Make bounded scans produce a sound complete verdict at scale.

**Details.**
- The notes identify a 183 GB pool with 2.14M objects. The relationship of that measurement to the 29–31 GiB figure needs confirmation; do not treat them as the same pool size.
- Historical task detail and provenance follow:

`ca-fsck` timed out at ~29-31 GiB (`FSCK_EXIT=159`); raising the budget from 180 to 600 s did not help. Since then the
scan can end partial with lower-bound counts (`--partial`) and can be scoped by `--namespace`
(`programs/disks/CommandFsck.cpp:29-67`, `Tools/CasFsck.h:262-271`). A partial report is not a verdict, so the soak's
phase-3 fsck-clean gate stays unarmed at scale. `SYSTEM CAS FSCK` cannot be bounded at all (CAS-55).
Direction: a resumable cursor, so successive bounded runs cover the pool and combine into one verdict, or a scan
sharded by namespace prefix whose partial reports merge. Re-measure scan time per GiB on the current binary first.

Provenance: BACKLOG/gc.md#fsck-scale-timeout [FSCK-SCALE-TIMEOUT]. Related: CAS-63 (harness timeouts). Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A measurement on the current binary gives fsck time per GiB and per object on a soak pool of at least 30 GiB
- [ ] #2 Successive bounded runs (or merged shards) produce one report equal to a single unbounded scan on a gtest pool
- [ ] #3 The soak's phase-3 fsck gate runs to a verdict at 30 GiB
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
From testing-and-ci.md (u13 merge): the timed-out pool was 183 GB / 2.14M objects; the cost is discovery (LIST), not the check budget.

First recorded: 2026-07-29 (660aab38fd2, by 'FSCK-SCALE-TIMEOUT')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 CasFsck.h has no cursor or resume mechanism; scan is bounded only by deadline/partial/namespace_prefix. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 7–10 working days + stand.
Assessment: size L, estimate 7–10 working days (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: schedule: Profile a current 30 GiB fixture first, then qualify bounded read-only continuation against an unbounded verdict.
Finding: Namespace scope omits global checks. Resume needs a global reduction, and partial can already render as OK in phase 3.
Remaining work: First record wall time/GiB and per object, inventory counts by key family, per-phase page/GET/HEAD counts, GC run/row counts and peak memory on a known current binary and >=30 GiB pool. Profile discovery and post-discovery separately. Fix the harness coverage gate with CAS-9/CAS-63 so partial counts cannot prove convergence or clean. Prefer one read-only continuation with durable client-local phase state on a quiesced pool for the first release.
Links: CAS-9 first for coverage semantics. CAS-502 supplies phase profiling and bounded readers, CAS-63 owns helper timeouts, and CAS-55 owns SQL cancellation. Coordinate CAS-139's advisory rowless manifest scan.
Owner questions: 1. May complete resumed verdicts require quiescence, or must the initial design support live writers and GC across process invocations? 2. Which store and phase-3 wall-clock cap define acceptance at 30 GiB?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-140
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б4, gate G4: pool is operable and verifiable).
What a user meets: `cas-fsck` on a real pool takes hours or does not reach a verdict, and a partial run exits with code 0.
Trigger and evidence: Observed (GCS 2026-11-19, 43,227 bodies): the summary took 2 min 23 s before GC, hung for 8+ min after GC and was killed at 12 min 43 s; `--detail` takes 0.29 s per manifest, about 3.5 h for 43k, killed at 27 min; `--verify-intents` took 14 min 43 s for 4,393 intents. In July: a 29 GiB pool, code 159 with no result after 731 s (CAS-140). Progress reporting by phase is already fixed; the speed is not.
Workaround today: Run `--namespace` and `--partial` in pieces; there is no overall verdict.
This task's part: A complete verdict on a ~30 GiB pool through a resumable or sharded scan; large, 7-10 d. Other tasks of the item: CAS-502, CAS-9, CAS-124.
Needs: Just the work.
---
<!-- COMMENTS:END -->
