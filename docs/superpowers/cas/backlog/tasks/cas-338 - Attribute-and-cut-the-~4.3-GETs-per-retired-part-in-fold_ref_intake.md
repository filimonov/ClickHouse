---
id: CAS-338
title: Measure why GC reads each retired part several times
status: To Do
assignee: []
created_date: '2026-10-01 12:20'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - gc
  - performance
  - research
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:low'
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
  - 'estimate:2-3d'
dependencies: []
priority: medium
ordinal: 431000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Attribute the object reads in garbage collection (GC) after a large DROP, then propose a measured reduction.

**Why.** The historical stand issued about 4.3 GET requests per retired part; the current intent protocol may have a different mix.

**Goal.** Count reads by key family and predict the cost and benefit of a safe change before implementing it.

`fold_ref_intake` remains in `CA/Gc/CasGc.cpp:2857`. Rebaseline on the current protocol; the 2026-10-01 counts below describe the historical stand.

**Details.**

Measured 2026-10-01 on the CAS-29.9 A/B stand: the round after a DROP of 20k parts issues 86 447 DiskS3GetObject on base and 86 214 on the branch, i.e. about 4.3 GETs per retired part, and fold_ref_intake alone is 287 s at 20 ms RTT (22 s whole round at 0 ms). After CAS-29.9 the janitor is no longer the bottleneck of a DROP; the intake reads are. Research first: split the 86k GETs by family (CASGCGet vs CASOtherGet in the per-round ProfileEvents of tmp/gc-cuts-stand/value/m1-ab-after-20000-lat0-1.json, then by key kind: _log entry, manifest body, ckpt, meta), name which reads the fold needs for owner edges and which are avoidable or batchable (read-ahead through the fold pool as CAS-30 did for .meta markers; manifest decode cache CAS-285). Then propose the cut with an A/B prediction before building anything.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The 86k GETs of the 20k-part DROP round are attributed per key kind with counts, in a report under docs/superpowers/reports/
- [ ] #2 A proposal names which reads are necessary, which are avoidable, the predicted GET count and round time, and the cost of the change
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
Grooming 2026-11-21. Verdict: valid (medium). Evidence: No report on the 86k-GET attribution found under docs/superpowers/reports (searched fold/intake names); task has no later note saying work started. Changes: area set to gc; size unset -> medium (M): attribution run on the stand plus a proposal; risk set to low; confidence set to plausible; impact:cost. Size: M. Links: Related to CAS-337 (same 20k-part DROP round). Would settle it: Whether the blob-intents GC changed the fold_ref_intake read pattern enough that the 4.3 GETs/part figure is stale.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the cited totals span two stand configurations, and bounded intake read-ahead already exists.
Size: M (unchanged). Estimate: 2–3 d spike.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Keep the attribution and prediction spike, and use a fresh matched DROP trace to choose whether to cut repeated manifest reads.
Finding: The 86k totals mix stand cells. Intake already overlaps reads. A historical memo saved ~30k GETs on a different binary.
Remaining work: Replay the stand first on a fresh current-format pool. Count exact retired parts, admitted records and manifest edges. Match one leader's phase windows by round UID and collect server-process deltas plus provider-side GETs by key kind, status and retry. Report logs (including absent frontier and cursor resume), checkpoints, manifests (unique and repeated takes), pool meta, catalog, seals/runs, intents/blobs, and unattributed traffic.
Links: CAS-29.9 supplied the archived stand. CAS-337 shares the no-batch case and cuts separate delete work. CAS-321.6 changes the DROP input stream, and CAS-321.8 can supply a repeatable stand.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-338
---
<!-- COMMENTS:END -->
