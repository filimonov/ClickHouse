---
id: CAS-91
title: "Check and bound the bytes read by orphan manifest sweeps"
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'touches:settings'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
dependencies: []
references:
  - CA/Gc/CasOrphanManifestSweep.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f29
priority: low
type: enhancement
ordinal: 126000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GC limits the number of nominated manifests but may read very large bodies.

**Example.** The old source estimate is about 25 GiB for 100 manifests of 256 MiB each.

**Goal.** Measure the actual read path and add a byte limit if needed.

**Details.**
- `planManifestCursorPage` caps nominations by count only (`nomination_budget`, `CA/Gc/CasOrphanManifestSweep.cpp:671,738`;
`manifest_sweep_delete_budget_keys` default 100). Manifests may be up to the stored-object limit, so count alone permits a large byte total per round (the source estimates ~25 GiB at 256 MiB manifests). Observed manifests are small
(otel.demo p99 68 KiB, max 912 KiB, audit F29), so first confirm which sweep step reads bodies and how much per round.

- Provenance: BACKLOG/gc.md [orphan-sweep-byte-budget]. Verified 2026-09-26 against 59494ebf366 (count-only budget).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A note states which sweep step reads nominated bodies and the worst-case bytes per round at default settings
- [ ] #2 If the worst case exceeds the round's memory budget, a byte cap exists and a gtest with oversized manifests shows it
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
First recorded: 2026-08-04 (f08734d17df, by 'orphan-sweep-byte-budget')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasOrphanManifestSweep.cpp:705,772,787: nomination_budget is a count (candidates.size() >= nomination_budget); no byte cap in the grep. Changes: none. Pointers stale: CasOrphanManifestSweep.cpp:671,738 moved to :705/:772.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2.5–4 d.
Assessment: size S -> M, estimate 2.5–4 d (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Document the actual byte and residency bounds, then size a sweep-local budget with tests for read-ahead and cursor progress.
Finding: Native default cap allows 25.10 GiB of returned bodies per round. The 64-slot window and retained edges need separate bounds.
Remaining work: Record AC1 in the GC design or task and measure compressed bytes returned, decoded bytes, peak buffered bodies and retained edge rows on a representative and a large-body page. Agree on a per-round transfer target and separate peak-memory envelope. Prefer a conservative stored-byte reservation before scheduling each GET, reconcile it against actual returned bytes, and bound the in-flight window independently.
Links: CAS-29.10 overlaps cutoff and carry semantics. CAS-358/CAS-315 address protection-view replay rather than nominated-body bytes. CAS-472 addresses LIST cost. No hard prerequisite.
Owner questions: 1. What transient memory allowance should sweep planning have on the smallest supported deployment, and is a cumulative transfer limit also required? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-91
---
<!-- COMMENTS:END -->
