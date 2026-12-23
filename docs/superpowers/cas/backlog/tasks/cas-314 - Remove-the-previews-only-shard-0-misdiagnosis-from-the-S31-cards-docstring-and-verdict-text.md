---
id: CAS-314
title: Correct the S31 garbage collection preview description
status: Done
assignee: []
created_date: '2026-09-26 14:44'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:ux'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s28_s33_corner.py
priority: low
type: chore
ordinal: 393000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** S31 reports a product defect that its own investigation disproved.

**Why.** The verdict says `previewDeletes` scans only shard 0, but it scans every shard.

**Goal.** Describe the comparison S31 actually makes.

**Details.**
- `previewDeletes` scans every blob-target shard (`CA/Gc/CasGc.cpp:4629-4636`, since `5f5fa5f7906`), and the S31 card's own 2026-07-18 RCA calls "previews only shard 0" a misdiagnosis (`utils/ca-soak/scenarios/cards/s28_s33_corner.py:593-600`).
- The card still states the old claim in its module docstring (`:14-16`), in the "scale used" verdict's expectation (`:515`) and in the comment before the dry run (`:555-556`), so a reader of a report sees a product defect that does not exist.

- Provenance: utils/ca-soak/scenarios/BACKLOG.md#S31-20260713T174441-1 and #S31-20260718T001753-1 (both fixed; this is the leftover prose); verified 2026-09-26 against 66087be0ffb (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 No text in `s28_s33_corner.py` says `previewDeletes` or `cas-gc-dryrun` covers only shard 0
- [x] #2 The S31 verdict text states the same-instant comparison the card actually makes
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
2026-12-01, stabilization: not taken as a small fix. Soak harness, other tree. Evidence: tmp/stab/batch-01/DOSSIER-E.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scenarios/cards/s28_s33_corner.py:15, :515 and :555 still state previewDeletes previews zeroInDegree only for target shard 0; :598 already calls that a misdiagnosis.. Changes: impact:ux; label quick-win. Pointers stale: CasGc.cpp:4629-4636 not rechecked..
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 0.5–0.75 h.
Assessment: size XS, estimate 0.5–0.75 h (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct the S31 wording in one harness-only commit and describe the actual count comparison.
Finding: All shards are scanned. S31 still blames shard 0 and compares separate pre-drain counts, not a shared snapshot.
Remaining work: Edit the module summary, scale verdict, pre-preview comment, error verdict, result and drain comments in `S31.run`. Make the expectation read “dry-run count ≥ post-drop fsck `pending_gc` count across all shards” and describe it as two samples taken before the forced drain. Remove the unmeasured claim that only full scale guarantees both shards are populated.
Links: CAS-324 owns the shared checkpoint's fsck/dry-run timing race. CAS-143 owns preview baseline diagnostics. Neither is a prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-314
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. The texts are corrected; the S31 run 20261223T040904 passed.
<!-- SECTION:FINAL_SUMMARY:END -->
