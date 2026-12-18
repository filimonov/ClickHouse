---
id: CAS-48
title: Fix the stale stage-B-7B sequencing comment in CasGc.cpp
status: Done
assignee: []
created_date: '2026-09-26 07:03'
updated_date: '2026-11-22 00:59'
labels:
  - 'area:gc'
  - 'area:docs'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:plausible'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
priority: low
type: docs
ordinal: 58000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The stage-B-7B sequencing fix (`bf396ffa50d1`, `58fd482a8008`; `kDefault = Authoritative` at `Gc/CasGc.h:65`) left one comment describing the old order. The source cited `Gc/CasGc.cpp:2877-2878`; the comment has moved and its current location is unconfirmed (the sentence near `CasGc.cpp:2874-2890` is about unprobed-namespace cursor accounting, not this). Locate it by content (`git log -S` on the old wording) and correct it, or record that it no longer exists.

Provenance: BACKLOG/gc.md [STAGE-B-7B-SEQUENCING] stale-comment residue; deferred-docs-fixes.md is closed, so this is the only tracker.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The stale sequencing comment is either corrected in place or shown (by `git log -S`) to have been removed already
- [ ] #2 No comment in `Gc/CasGc.cpp` describes the pre-`Authoritative` handoff order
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: grep -i 'stage.B|7B|stage-B' and 'advisory|until stage|stage [A-C]' in Gc/CasGc.cpp of cas-pr1: no hits; the only stage-B mention is Gc/CasGc.h:689 (about narrowing the gate, not the old handoff order). Changes: none. Pointers stale: CasGc.cpp:2877-2878 no longer holds a stage-B comment. Would settle it: the original wording of the stale comment is unknown, so removal is inferred from absence of any stage-B comment; AC #1 asks for a git log -S proof or an in-place fix.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> done (high), unchanged.
Size: XS (unchanged). Estimate: 10–20 min to close.
Assessment: size XS, estimate 10–20 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as done: The historical flip removed the identifiable pre-flip handoff wording, and the current comments describe selective suppression. (status set to Done)
Finding: Pickaxe finds the pre-flip handoff wording removed by 58fd482a8008. Both release refs carry the corrected posture.
Remaining work: Close with the pickaxe result and current locations. No source, format, or test changes. `src/Disks/tests/gtest_cas_gc_frontier_gate.cpp:1842–1889` explicitly selects suppression for the handoff test, while the authoritative case at :2992–3037 asserts a physical delete and removal of an unmatched old life from the successor.
Links: No prerequisite or unblock. CAS-34 covers the surviving fsck-backstop claim, and CAS-35 covers the one-shot work loss. No stabilization commit for CAS-48.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-48
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: The historical flip removed the identifiable pre-flip handoff wording, and the current comments describe selective suppression. Pickaxe finds the pre-flip handoff wording removed by 58fd482a8008. Both release refs carry the corrected posture.
<!-- SECTION:FINAL_SUMMARY:END -->
