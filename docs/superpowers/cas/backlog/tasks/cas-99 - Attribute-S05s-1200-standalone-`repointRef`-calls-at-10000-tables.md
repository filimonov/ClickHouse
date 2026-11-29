---
id: CAS-99
title: "Find the cause of extra reference updates in the full-scale soak"
status: To Do
assignee: []
created_date: '2026-09-01'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-83
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp
  - utils/ca-soak/scenarios/cards/s03_s05_scale.py
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: medium
type: research
ordinal: 137000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The full-scale soak recorded unexplained reference updates. Their effect on CAS users is not yet known.

**Why.** The S05 run saw 1,200 updates for 10,000 tables, where the test expected zero.

**Goal.** Identify the operations and decide whether they need a fix.

**Details.**
- The earlier removal hypothesis is unproven. The deep study says historical rename bypassed the counted path; current ordinary removal skips rename and unlink. Re-run full S05 with the original sparse profile on a dedicated pool. Pin samples to one server incarnation, map namespaces to table UUIDs, and join windowed `ref_repoint`, `ref_move`, drop and publish rows with part and cleanup logs. See `CAS-83`, `CAS-146`, `CAS-15` and `CAS-220`.
- Historical record, as originally reported; current corrections are above:

S05 at `--scale full` (2026-09-01, 10,000 tables, one insert each) observed `CASRefRepoint` = 1,200 where the card expects 0 (`utils/ca-soak/scenarios/cards/s03_s05_scale.py:179-192`). It does not reproduce at `dev` or `ci`.
`CASRefRepoint` is incremented only in `CachedPartFolderAccess::repointRef` (`R/Parts/PartFolderAccess.cpp:545`), whose production caller is the committed-part branch of `ContentAddressedTransaction` (`R/ContentAddressedTransaction.cpp:421`).
Leading hypothesis: these are the `delete_tmp_*` repoints of part removal after merges (gc.md `[PART-REMOVAL-REPOINT]`, audit F2), which only appear once old parts expire inside the window. If so, the card's premise is wrong and the two findings are one.

Provenance: BACKLOG/performance.md#s05-standalone-repoints. Verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The operation behind the repoints is named from `cas_log` `ref_repoint` rows or a stack sample
- [ ] #2 Its count is shown to scale with tables, parts or GC rounds
- [ ] #3 Explain the S05 verdict. Merge a proven removal finding into `[PART-REMOVAL-REPOINT]`, or file a separate bug.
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
First recorded: 2026-09-01 (9deed66b471, by 's05-standalone-repoints')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: CASRefRepoint still incremented at Parts/PartFolderAccess.cpp:741 and still asserted 0 by the S05 card (s03_s05_scale.py:179-186); no attribution recorded in the task. Changes: none. Pointers stale: R/Parts/PartFolderAccess.cpp:545 is now :741; CachedPartFolderAccess.cpp name in the card comment. Would settle it: a full-scale S05 re-run on the 26.8 code, since a same-namespace rename is now a ref-log Move (see CAS-83 notes) and the delete_tmp_ hypothesis may no longer produce repoints.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the historical rename took a different call path from the counted repoint, and today's ordinary removal skips the rename and unlink batch.
Size: S -> M (label updated). Estimate: 9–14 h + full runs.
Assessment: size S -> M, estimate 9–14 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Qualify the current full S05 window and attribute any nonzero delta to a specific committed-ref edit before revising the oracle.
Finding: The historical rename bypassed the counted repoint. Current ordinary removal skips rename and unlink; S05 attribution is open.
Remaining work: First run full with the original sparse profile on a dedicated pool and pin the per-node start and end samples to the same server incarnation. Capture windowed raw `ref_repoint`, `ref_move`, drop and publish rows with namespace-to-table UUID mapping, and join MergeTree part and cleanup logs by node, part and time.
Links: CAS-83 is the recorded dependency and supplies the shipped control. CAS-146 has related historical manifest audit. CAS-15 owns wasted staging work for genuine repoints. CAS-220 delegates S05 here.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-99
---
<!-- COMMENTS:END -->
