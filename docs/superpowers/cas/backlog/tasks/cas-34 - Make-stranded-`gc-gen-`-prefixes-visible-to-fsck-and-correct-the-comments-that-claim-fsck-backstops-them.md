---
id: CAS-34
title: Show stranded GC generations in fsck
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'area:gc'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - CA/Tools/CasFsck.cpp
  - CA/Pool/CasServerRoot.h
  - src/Disks/tests/gtest_cas_s3_staging.cpp
priority: medium
type: bug
ordinal: 44000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Leftover GC generation objects can consume storage without appearing in fsck.

**Example.** A stranded `gc/gen/` snapshot can contain bytes proportional to the number of edges.

**Goal.** Add a bounded advisory inventory and correct inaccurate comments.

**Details.**
- `Gc/CasGc.cpp:1501` still calls fsck the backstop. The current generation cleanup drains prefixes before advancing its cursor (`Gc/CasGc.cpp:5135-5141`); do not assume every interrupted cleanup strands a prefix. Exclude adopted and pinned generations.
- Historical context (corrected above where needed): Three comments in `runRegularRound`'s hand-off block (`CA/Gc/CasGc.cpp:1031-1032,1052,1072`) say a skipped or crashed
generation prefix is left to fsck, but `runFsck` lists only namespace roots, blobs and manifests
(`CA/Tools/CasFsck.cpp:529,730,915`) and never `gc/`. Such prefixes (whole snapshot runs, O(edges) bytes) appear in no
counter and no size. Owed: fix the prose, add a bounded advisory count of `gc/gen/` generations below
`snap_pruned_through`, then decide on a reclaimer. Same sweep: the false "GC lists `blobs/`" claims at
`CA/Pool/CasServerRoot.h:622` and `src/Disks/tests/gtest_cas_s3_staging.cpp:961`.

Provenance: BACKLOG/gc.md#stranded-generation-prefix-invisible-to-fsck (2031-triage CAS-074); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 fsck reports the count and bytes of `gc/gen/` generations below the prune cursor, bounded in requests
- [ ] #2 No comment claims fsck or GC does something it does not do
- [ ] #3 A test leaves one stranded generation and sees it in the fsck report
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
u03-gc-c merged the hand-off single-crash leak here (no separate task).

First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-074')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGc.cpp:1397,1417 still say fsck is the backstop; Tools/CasFsck.cpp has no gc/gen listing. Changes: none. Pointers stale: CasGc.cpp comment lines moved (1031-1072 -> about 1397-1417).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2 days + CI.
Assessment: size S -> M, estimate 1.5–2 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Add a bounded, read-only advisory inventory and correct the hand-off comments, leaving deferred reclamation to CAS-35.
Finding: Fsck never lists gc/gen. Count only observed bytes past the cursor after excluding adopted pins.
Remaining work: Add a bounded pool-wide inventory to CLI fsck, for example an explicit `--scan-gc-generations` with a capped page budget and existing `ToolDeadline`. Reuse the exact compatible state/seal cut from the snapshot reader, retain the state token, cursor and referenced generation IDs, and confirm the token after staging the advisory counts. Exclude the adopted generation and every generation pinned by its runs.
Links: CAS-35 depends on this diagnostic and owns deferred reclamation. CAS-139 is a sibling physical inventory gap and can share paging or reporting conventions. CAS-386/CAS-40/CAS-372 concern seal retention, which this task need not change.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-34
---
<!-- COMMENTS:END -->
