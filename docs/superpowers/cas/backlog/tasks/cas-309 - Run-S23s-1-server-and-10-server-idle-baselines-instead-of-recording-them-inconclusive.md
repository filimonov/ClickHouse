---
id: CAS-309
title: 'Measure S23 idle request rates for one, two and ten servers'
status: Done
assignee: []
created_date: '2026-09-26 14:38'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s23_s27_misc.py
  - utils/ca-soak/docker-compose-10replicas.yml
priority: low
type: task
ordinal: 388000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The S23 idle request budget can report zero despite real requests.

**Why.** The counter filter expects `Cas`, while the CAS counters use `CAS`.

**Goal.** Measure request rates and memory for all three server counts in a reproducible run.

**Details.**
- S23's spec asks for idle shared-pool baselines at 1, 2 and 10 servers. The card previously hard-coded the 1-server and 10-server cases as inconclusive because "compose is fixed at 2 servers" (`utils/ca-soak/scenarios/cards/s23_s27_misc.py:64-73`). That premise is gone: `utils/ca-soak/docker-compose-10replicas.yml` runs ten servers on one pool, and a 1-server run needs only ch1 or a one-node compose. The card now runs all three variants (`s23_s27_misc.py:62-80`). Its `Cas` counter filter misses uppercase `CAS` counters, so the idle cost per added server (GC rounds, lease renewals, S3 requests per idle minute) is not reliably measured. The 2-server idle-memory verdict is a separate question owned by CAS-97.
- Provenance: utils/ca-soak/scenarios/BACKLOG.md#NEXT-TASK-scenario-infra-and-inconclusives (S23 item). The entry's other items are owned elsewhere: S15 by CAS-220.1, S16 by CAS-5, S29 by CAS-220.2, drain cost by CAS-215; S20 and S21 pass at full scale (2026-08-31). Verified 2026-09-26 against 66087be0ffb (cas-gc-rebuild); ca-soak is not on altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 S23 runs its 1-server and 10-server variants and reports idle S3 requests per minute and memory for each
- [x] #2 `RUN_HISTORY.md` has a pass-or-fail S23 row covering all three server counts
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
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: utils/ca-soak/scenarios/cards/s23_s27_misc.py:62-80 now loops over 1-, 2- and 10-server variants with cluster_boot.reset_cluster (no 'compose is fixed at 2 servers' text left); RUN_HISTORY.md lines 705 and 722 show S23 pass at dev and ci scale (b92bd24789c9, 2026-11-19).. Changes: impact:operability. Pointers stale: s23_s27_misc.py:64-73 hard-coded-inconclusive premise no longer present.. Would settle it: Not checked that the report carries idle S3 requests per minute and memory for each of the three server counts (AC#1), nor a full-scale row..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the three variants ran, but the request-budget verdict is vacuous and the variant support is uncommitted.
Size: S (unchanged). Estimate: 3.5–5.5 h + run.
Assessment: size S, estimate 3.5–5.5 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Preserve the three-variant run support and finish the idle request-rate measurement on a reproducible harness revision.
Finding: All three ran in a dirty harness. A case mismatch makes the S3 budget always zero despite nonzero request counters.
Remaining work: Land the local variant loop with the measurement fix. In `S23._idle_window`, report complete interval and whole-window request deltas divided by measured elapsed minutes, including between-round lease traffic. Use one counter family. `src/IO/S3/PocoHTTPClient.cpp:330–354` counts disk requests in both the generic and disk families.
Links: CAS-97 owns the 60-minute memory verdict. CAS-356 overlaps in lease-counter interpretation. CAS-220.1, CAS-5, CAS-220.2 and CAS-215 are separate campaign items. This can be one harness commit outside a product stabilization PR.
Owner questions: 1. Should the published baseline retain one explicit GC call per interval for comparability, or should the headline rate measure background-only idle traffic with explicit GC cost reported separately?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-309
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. The S23 run 20261223T040610 (dev scale) covers 1, 2 and 10 servers with the idle S3 requests and memory of each; its `RUN_HISTORY.md` row is a pass.
<!-- SECTION:FINAL_SUMMARY:END -->
