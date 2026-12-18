---
id: CAS-435
title: >-
  Backport PR 2730 to antalya-26.6: orphan sweep nominates a rowless manifest
  with no floor check
status: Done
assignee: []
created_date: '2026-11-05 13:00'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:gc'
  - 'origin:ci'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
priority: high
type: bug
ordinal: 538000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
https://github.com/Altinity/ClickHouse/pull/2730 (antalya-26.8, k-morozov) closes a data-loss race in `planManifestCursorPage` (`Gc/CasOrphanManifestSweep.cpp`): a manifest whose namespace has no catalog row in the page's catalog cut was nominated at once, with no mount-floor check, on the premise that a rowless manifest belongs to a dead life. A writer stages a manifest before `precommitAdd` creates the row, so a namespace being created or recreated lost its first manifest. The fix applies the floor to rowless namespaces and re-reads the catalog (`K1`) after the floor observations, retaining any candidate whose row appeared or changed.

The same planner code is on antalya-26.6, and the race was seen there: https://github.com/Altinity/ClickHouse/pull/2573, TSan integration shard 6/6, `test_cas_replicated_relink` twice, node2's orphan sweep deleted the receiver's freshly written relink precommit manifest 100-300 ms after the write, while the `ref_catalog` write was retrying a 412; the fetch fell back to a byte copy. Logs under `tmp/pr2573/` of the master worktree.

Cherry-pick the seven non-merge commits of PR 2730 onto antalya-26.6 and run `CASOrphanManifestSweep*`, `CASOrphanSweepRequests*`, `CASSweepDeletionPremise*` plus `test_cas_replicated_relink` under TSan.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 PR 2730 is merged into antalya-26.8
- [ ] #2 A backport PR lands the same change on antalya-26.6 with the new gtests green
- [ ] #3 `test_cas_replicated_relink` passes under TSan on antalya-26.6 without the byte-copy fallback in the node2 log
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
2026-11-05: PR 2730 merged into antalya-26.8 as 856ca70a4ff (13:24 UTC). Remaining: the antalya-26.6 backport (AC#2, #3).

2026-11-06: local branch port/antalya-26.6/cas-from-26.8 (worktree wt-266-lifecycle, base 52c95e21002) carries the -m 1 cherry-pick of 856ca70a4ff as e7b45306ba3 (conflicts: CasOrphanManifestSweep.cpp keeps the min_active_build_sequence == max sentinel test and the 26.6 mountRequests admission in sweepNamespace; CasDecommission.cpp comment) plus PR 2773 (encrypted CAS disk refusal) as 300a8c155c7. Release build OK; CAS* gate result in tmp/lanes/REPORT.md of the master worktree.

2026-11-06: PR https://github.com/Altinity/ClickHouse/pull/2806 (head 300a8c155c7, base antalya-26.6) opened with 2730 + 2773; CAS regression job ticked. Related port in the other direction: PR 2805.

CI of PR 2806 @300a8c155c7 (2026-11-06): builds green. Reds: GroupingAggregatedTransform (issue 2795; PR 2802 merged into 26.6 at 10:37 after the run started), python-bottle arm64 image on amd64 runners (test_cas_gcs, relink liveness, glue, sts), test_scheduler_query (docker CPU range on a 12-CPU runner), SQLLogic on an arm64 runner, test_s3_cluster::test_graceful_shutdown (26.6 base). Nothing from the ported 2730/2773. Rerun needed.

2026-11-07 audit: open PR https://github.com/Altinity/ClickHouse/pull/2806 (base antalya-26.6).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text: AC#1 (PR 2730 merged into antalya-26.8) ticked, AC#2/#3 open; status In Progress, last update 2026-11-06 (15 days, under the 30-day staleness line). Changes: none. Would settle it: whether a backport PR to antalya-26.6 exists or merged: that branch is not in the checked worktree.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the 26.6 backport and unit evidence are present, and only the targeted TSan integration proof is open.
Size: unset -> S (label updated). Estimate: 3–5 h + TSan.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Keep the landed backport recorded and narrow the open item to TSan verification of the two original node2 relinks.
Finding: #2806 landed on 26.6 with green unit evidence. Its CI skipped TSan, so the two relink cases still need proof.
Remaining work: Run those two selectors under TSan on 26.6, followed by the full relink suite if the targeted cases pass. Archive node2 logs and match the table, part and disk for each zero-byte completion, preserving the projection, attach and row checks. Repeat the original paths with GC active.
Links: CAS-36 overlaps the shipped floor and second-cut behavior. CAS-358's proposed order differs and is independent of this verification. CAS-436 is the opposite release port. No new stabilization commit is needed for the delivered fix.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-435
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (nothing left to port).
Workaround: Not needed: the fix is already on 26.6.
Consequences: The orphan sweep could remove a receiver's fresh relink manifest (fixed).
Exposure: Replicated relink under GC; already fixed on 26.6.
Fix: Landed on 26.6 on 2026-11-10 before the freeze (#2806, merge `4237a188e5f`).
Effect on this task: Nothing left to port; the open TSan verification adds no code, so the task is a candidate to close; a defect found by that run would be judged again.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
