---
id: CAS-221
title: "Complete a four-hour chaos soak and measure server memory"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'complexity:large'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:soak'
  - 'impact:availability'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2w'
milestone: m-0
dependencies:
  - CAS-140
  - CAS-29.9
  - CAS-93
  - CAS-215
  - CAS-214
references:
  - utils/ca-soak/soak/run.py
  - utils/ca-soak/scenarios/RUN_HISTORY.md
documentation:
  - docs/superpowers/cas/2026-09-16-msan-cas-s3-shard-budget-rca.md
priority: high
type: task
ordinal: 279000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A four-hour chaos soak has not established long-running stability.

**Why.** A 2026-06-28 attempt stopped at about 106 minutes; an earlier run reached about 49 GiB RSS.

**Goal.** Complete the soak, verify the pool, and record memory through hour four.

**Details.**
- No qualifying soak has completed 4 hours with chaos and a complete final verdict. One attempt (2026-06-28) stopped at ~106 min on the TTL-band oracle, since fixed (`utils/ca-soak/scenarios/RUN_HISTORY.md:70`); a `workers=6` attempt was stopped because the pool grew 2.4 GB/min against a 60 GiB watchdog floor (`:68`). An earlier hour-4 run ended in a server out-of-memory at ~49 GiB RSS (B165). The streaming `publishBlob` path (`fe80d150eec7`) should have removed the full-body copy, but nothing has re-measured it. A long soak would provide evidence of long-running stability before a customer cluster. Remaining blockers: fsck reaching a verdict at scale, the janitor page budget and batched deletes (2026-09-16 MSan RCA K1-K3), and the harness's false failures.
- Provenance: BACKLOG/testing-and-ci.md [4h-continuous-chaos-soak]; absorbs [B165] (operability-and-introspection.md#b165-server-oom-hour4-soak, merged by u09-oper-c). Verified 2026-09-26 against 8b87aa15d21. Priority High, M1: the only long-running stability evidence before the first deployment.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A phase-3 soak with chaos runs 4 hours to completion with `dangling=0` and a complete fsck verdict at the end
- [ ] #2 Peak server RSS stays flat through hour 4: no growth trend after warm-up, and nowhere near the ~49 GiB of B165
- [ ] #3 The run and its metrics are recorded in `RUN_HISTORY.md`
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
First recorded: 2026-09-26 (5245fbc7a76, by '4h-continuous-chaos-soak')

Merged from u19b-soak (merge into CAS-221): Third non-CAS blocker from the 2026-07-07 4h chaos run, still open: the pool budget cannot be held. `_THROTTLE_MAX = 1.0` s per insert (`utils/ca-soak/soak/run.py:1166`) is the heaviest pacing and never stalls inserts, RustFS does no background compaction, and merge and mutation write amplification outpaced insert pacing (pool reached 187 GB in 4 h). Options recorded: a compacting store on the stand, a lower object-count scale, or a throttle that fully stalls inserts over budget. The run's other two blockers are handled: the TTL-band abort by `4501cc8415c`, fsck at scale by CAS-140. CAS correctness held through that run: replica agreement and `dangling=0` while fsck completed.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scenarios/RUN_HISTORY.md: the only SOAK-4h-chaos rows are 2026-06-27/28 (lines 67-70, last one failed at ~106 min); no later 4 h run recorded.. Changes: impact:availability; impact:operability.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 5–7 days excluding major fsck work.
Assessment: size L, estimate 5–7 days (bucket 2w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Qualify one reproducible four-hour phase-3 run after proving the stand capacity, final fsck gate and actual fault coverage.
Finding: July reached 187 GB with one of 81 faults and lost complete fsck. Current phase 3 can still finish without a verdict.
Remaining work: Pin the binary, harness revision, backend, fresh prefix, seed, worker/TTL scale, disk and memory limits and expected fault classes. Pick a smaller representative workload with measured capacity first. If that cannot sustain the minimum churn, use a verified larger or compacting store, or add an insert-admission stop that still allows reclamation and explicitly fails a run with too little workload.
Links: CAS-93 and CAS-215 share the convergence budget work. CAS-214 should precede a near-TTL fault schedule. CAS-140 is required if the chosen pool cannot deliver a complete scan within budget. CAS-29.9's code is present.
Owner questions: 1. Does the gate mean four hours of phase 3 with its current two-hour nominal fault window, or four hours of fault exposure plus warm-up and final drain? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-221
---
<!-- COMMENTS:END -->
