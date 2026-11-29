---
id: CAS-98
title: "Identify the manifest left after the S10 GC test"
status: To Do
assignee: []
created_date: '2026-08-31'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:soak'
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
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-7
references:
  - utils/ca-soak/scenarios/cards/s09_s11_mutations.py
  - utils/ca-soak/scenarios/RUN_HISTORY.md
priority: medium
type: bug
ordinal: 136000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Repeat the full-scale S10 test and identify any surviving manifest.

**Why.** One run reported an unreachable manifest after three GC fixpoint samples.

**Goal.** Determine whether the object is a leak or expected bookkeeping.

**Details.**
- S10 at `--scale full` (2026-08-31, `7278a1e183f`) ended with fsck `unreachable: 1, dangling: 0` of 163 reachable, classified `leak` as `unreachable:_manifests: 1`; `reclaimable_drain_check` called it reclaimable and `gc_fixpoint_history = [1, 1, 1]`.
The residual came from the lightweight-delete workload. `graduation_drain_history` in the same run had one 128 in a run of ones.
One full S10 run after `0aa331b8c7a` passed, which does not rule out a rare residual.
Before calling it a defect: name the object and what points at it; a manifest published after the fold's coverage seal is bookkeeping, not a leak. Derive the verdict from `cas_gc_log` and fsck, not `cas_log`.

- Provenance: BACKLOG/performance.md#s10-manifest-residual. Verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S10 at `--scale full` is run at least three times on HEAD and every run's fsck residual is recorded
- [ ] #2 Any surviving unreachable manifest is identified by key, with its publisher and why GC did not reclaim it
- [ ] #3 The outcome is either a filed GC bug with a failing test, or a documented bookkeeping classification the card accepts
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
First recorded: 2026-08-31 (c75b227db67, by 's10-manifest-residual')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: utils/ca-soak/scenarios/RUN_HISTORY.md: the only S10 --scale full run is 2026-08-31 (fail, line 595); later S10 runs (2026-11-18/19, lines 622/654/713) are dev/ci scale and pass; AC #1 (three full runs) not met. Changes: none. Would settle it: three full-scale S10 runs on current HEAD with the fsck residual recorded.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 10–18 h + full runs.
Assessment: size S -> M, estimate 10–18 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Run three instrumented full-scale S10 repetitions and track each residual through the physical ref life, folded coverage and manifest sweep.
Finding: The archive names the 1,650-byte manifest. Three equal fsck samples do not prove three sweep visits.
Remaining work: Pin the binary and harness revisions, run the historical seed plus two distinct full seeds, and retain the survivor/checksum and patch-part oracles. Capture complete detailed fsck, successful round and attempt IDs, adopted seal and sweep cursor through a pass covering the exact key. For each survivor exact-read the body and match its build and publisher to the catalog life, checkpoint, ref records and mount floor.
Links: CAS-7 is the recorded audit dependency. Reproduction and exact-key diagnosis can proceed independently using fsck and round logs. CAS-36 and CAS-46 cover neighboring sweep and post-adoption cleanup guarantees. CAS-220 delegates S10 here.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-98
---
<!-- COMMENTS:END -->
