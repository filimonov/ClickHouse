---
id: CAS-345
title: Explain marker read-ahead on legacy GC branches
status: Done
assignee: []
created_date: '2026-10-07 20:29'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:none'
  - cas
  - gc
  - docs
  - 'area:gc'
  - 'risk:low'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1h'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
dependencies:
  - CAS-30
priority: low
type: docs
ordinal: 439000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Explain the age and role of the prefetched marker in the legacy garbage collection (GC) gate and its test.

**Why.** Issue #2486 questioned a decision based on prefetched bytes.

**Goal.** Document the actual reservation bound and distinguish it from the remaining publisher races.

The gate and test are absent on current intent CAS. On the marker release refs, the old `gc_io_concurrency + 1` claim below is incorrect: the cap is `4 * concurrency`, or zero at concurrency at most 1. It bounds outstanding reservations, not elapsed time or all scanned rows. `CAS-334` tracks the residuals; it has not yet proved their closure.

**Details.**

Issue https://github.com/Altinity/ClickHouse/issues/2486 read `confirm_condemned_marker` (CasGc.cpp, CAS-30 branch) as a stale decision: the gate accepts the marker value the graduation read-ahead fetched, not a GET issued at the gate. The behaviour is intended and covered: the GET is issued after the round cut when a read-ahead slot is free (historically claimed window = gc_io_concurrency + 1; corrected bound above), so the value is at most a window of graduating entries old, inside the same fold; a `Clean` landing in that gap belongs to the 10.1/10.2 residuals of the CAS-30 spec (extdrop, late `Clean If-Match`), which a read at the gate does not close either, and which CAS-334 aims to close, pending proof. Model: `MarkerPrefetch` flag of `CaGcCondemnMarkerGate` (363b4193634), all green rows stay green, the only violation is the 10.1 residual.

The comment at `confirm_condemned_marker` and the test `GraduationReadAheadDecidesOnTheFetchedValue` (gtest_cas_gc_read_ahead.cpp) say "read after the cut" but not the staleness bound or why it is covered. Prose only, no behaviour change. Promised in the issue reply.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The legacy `confirm_condemned_marker` comment explains the post-cut read, reservation bound, and spec 10.1/10.2 residuals tracked by CAS-334.
- [ ] #2 Comment at `GraduationReadAheadDecidesOnTheFetchedValue` states what it pins and why that is the intended behaviour, with the same pointer
- [ ] #3 No code change; `CAS*` gate unchanged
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
2026-12-01, stabilization: not taken as a small fix. The gate and its test do not exist on this branch. Evidence: tmp/stab/batch-01/DOSSIER-E.md.

2026-12-23, checked at 65159a3eefb0. The gate and the test do not exist on 26.8. They remain on 26.6, where the comment edit was dropped by the 2026-11-22 freeze.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: obsolete (high). Evidence: cas-pr1 src/Disks: grep finds no confirm_condemned_marker and no GraduationReadAheadDecidesOnTheFetchedValue; tests/gtest_cas_gc_read_ahead.cpp now holds only CASGCReadAhead.* tests (Hit/Miss/Duplicate/...); Gc/CasGc.cpp keeps only the CASGCRetiredGraduated counter (lines 52, 121). The commented code and test do not exist. Changes: area set to gc; size unset -> trivial (XS): n/a, subject gone; risk set to low; confidence set to solid; type unset -> docs: comment-only change. Size: XS. Links: CAS-334 (the fix this comment points to) is also obsolete on this branch.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: obsolete -> rewrite (high), CHANGED: both marker-based release refs retain the gate and the fixture, and the requested window formula is stale.
Size: XS -> S (label updated). Estimate: 45–60 min + CI.
Assessment: size XS -> S, estimate 45–60 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Limit the two comment edits to maintained marker-based release lines and document the actual read window and unresolved residuals.
Finding: Both marker-based release refs keep the gate and test. The window is 4× concurrency, with zero at concurrency 1.
Remaining work: Edit only the legacy gate and fetched-value test comments. State the actual reservation cap, inline behavior at concurrency 1, and why a prefetched value from the same post-intake fold suffices for the existing argument. Cross-reference CAS-30 spec §5.6 and §10.1–10.2 and say CAS-334 tracks the remaining `Clean` races. Keep the hook and assertions unchanged.
Links: CAS-30 shipped the legacy gate, CAS-29.4 covers its read-ahead, and CAS-334 owns the residuals. No need to wait for CAS-334 to explain present behavior. One comment-only commit if the legacy branch is in stabilization scope.
Owner questions: 1. Should the comments target 26.6 only, both marker-based branches if the 26.8 base remains supported independently, or neither if the remaining legacy change is out of scope?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-345
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Legacy GC comments lack the read-window explanation.
Exposure: Maintainers.
Fix: Under 1 h.
Effect on this task: The 26.6 comment edit is dropped; the decision remains for the 26.8 marker line.
---
<!-- COMMENTS:END -->
