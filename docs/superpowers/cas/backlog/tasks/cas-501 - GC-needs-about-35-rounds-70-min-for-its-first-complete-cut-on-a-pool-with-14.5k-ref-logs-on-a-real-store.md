---
id: CAS-501
title: >-
  GC needs about 35 rounds (70 min) for its first complete cut on a pool with
  14.5k ref logs on a real store
status: To Do
assignee: []
created_date: '2026-11-19 10:38'
updated_date: '2026-11-22 10:33'
labels:
  - cas
  - gc
  - performance
  - cloud
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2w'
  - 'ga-20261122:blocker'
  - 'ga-gate:G3'
dependencies: []
priority: high
type: enhancement
ordinal: 606000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Real GCS, pool `ca_live_20260902_r1` after `cas-migrate-pool` (43,227 bodies, 14,511 ref logs): every GC round logged `destructive work SUPPRESSED this pass — ... frontier INCOMPLETE (2 of 4 namespace(s) proven; unproven: intake_slice_cut=2)`. `fold_ref_intake` stops at 60 s per round and applies 361-467 ref logs (about 7 per second); rounds took 70-219 s (average 109 s). After 33 rounds / 73 min 13,843 of 14,511 logs were applied and no body had been deleted; 27,211 rows were condemned with confirmed intents. The suppression is correct (an incomplete cut must not delete); the cost is the intake rate. Not measured: whether intake reads ref logs one at a time (the rate suggests serial GETs at about 140 ms each). To do: measure intake concurrency; read ahead ref logs on the GC I/O pool; decide whether the 60 s slice should scale. Evidence: `tmp/intents/cloud/round2/gcs/ca_live_20260902_r1/` (`gc_rounds.tsv`, server logs). Not a regression of the blob-intents change; it decides how long a large migrated pool waits for its first reclaim.
<!-- SECTION:DESCRIPTION:END -->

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
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/CasGc.cpp has GcReadAhead (line 2057) and the intake budget kRefIntakeBudgetMs = 60 s (CasGc.h:441), matching the task; no sign of a ref-log read-ahead for the intake. The measurement is in the task text. Changes: area set to gc; size unset -> medium (M): measure, read-ahead on the I/O pool, decide on the slice; risk set to medium; confidence set to plausible; impact:cost; type unset -> enhancement: faster intake on large migrated pools. Size: M. Links: Related to CAS-491 (cold cursor resolution) and CAS-338 (intake GETs). Would settle it: Intake read concurrency on a real store: serial GETs at about 140 ms each, or already windowed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: exact ref-log read-ahead already exists, and the first complete cut was extrapolated.
Size: M (unchanged). Estimate: 3.5–5.5 d + stand.
Assessment: size M, estimate 3.5–5.5 d (bucket 2w), complexity medium, risk medium -> high, certainty high.
Recommendation: rewrite the task: Measure the remaining catch-up bottleneck under the existing read-ahead before changing intake or pacing.
Finding: Ref logs already read ahead. GCS observed 33 incomplete rounds. Profile ordered manifest waits and pacing before changing the slice.
Remaining work: Reproduce a fixed migration backlog to completion on a fresh GCS prefix. Compare concurrency 1 and 16 with otherwise matched data and settings. Record first complete adopted cut, first permissible and actual body delete, seal cursor progress, and per-family outstanding GETs, wait, latency, retries and waste. Separate cold cursor, ordered ref take, single-edge manifest wait, reduction/intent creation and interval.
Links: CAS-338 shares read attribution but targets a large DROP. CAS-491 owns cold resume across leader changes. CAS-29.10 owns pacing and deadline integration. CAS-502 shares the migrated-pool fixture. No mandatory predecessor for attribution.
Owner questions: 1. What first-complete-cut target should qualify this work on GCS: an elapsed-time SLO for a fixed backlog, or a sustained intake rate at stated request latency and concurrency?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-501
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б3, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Space is not freed as fast as it accumulates. On 26.6 (issue #2429: 2 replicas, 94 tables, default settings) a GC round grew from 98 s to 2800 s in 10 days, deletes hit the 5000-per-round cap, and about 520k bodies waited for deletion. On 26.8 the budgets are removed, but the global LIST, the missing round deadline and a whole-catalog rewrite per dropped row remain, and nothing was measured at real volume.
Trigger and evidence: Observed on 26.8: GCS 2026-11-19 after migration: 33 rounds in 73 min, 13,843 of 14,511 logs applied, 27,211 rows condemned, 0 bodies deleted (CAS-501). Round failures under frequent `CREATE`/`DROP` (CAS-463) reproduced earlier; current severity is unknown.
Workaround today: None; a manual `GC RUN` hits the same phases.
This task's part: Records the 26.8 GCS observation (33 rounds, 0 bodies deleted) and sets the target of the long run. Other tasks of the item: CAS-29, CAS-29.1, CAS-29.10, CAS-321.3, CAS-463.
Needs: Owner decision: the target (CAS-501 question 4).
---
<!-- COMMENTS:END -->
