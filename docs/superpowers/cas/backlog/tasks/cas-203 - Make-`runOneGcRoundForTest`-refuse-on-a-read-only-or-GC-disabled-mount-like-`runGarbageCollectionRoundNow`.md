---
id: CAS-203
title: Apply production GC gates to the test seam
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
priority: low
type: bug
ordinal: 260000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Tests can run a GC round through a seam that skips production admission checks.

**Why.** `runOneGcRoundForTest` does not check read-only or `gc_enabled`; the SQL path checks both.

**Goal.** Make tests exercise the same gates as the production command.

**Details.**
- Current review: ContentAddressedMetadataStorage.cpp:369-374 and :623-629 show the difference.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `runGarbageCollectionRoundNow` opens with `checkNotReadOnly("GC round")` and a `gc_enabled` refusal (`CA/ContentAddressedMetadataStorage.cpp:614-619`).
  - `runOneGcRoundForTest` (`:361-366`) starts at `checkOpAdmitted(CasOpClass::Admin)` with neither, on both branches.
  - A gtest driving the seam on a `<readonly>` mount runs a destructive round the SQL verb would refuse, so a regression in those gates is invisible.
  - Provenance: BACKLOG/testing-and-ci.md#gc-round-test-seam-drops-two-gates; verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The seam applies both gates, or calls the production method
- [ ] #2 A gtest shows the seam refuses on a read-only mount and on a GC-disabled mount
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
- First recorded: 2026-08-21 (2583e3427aa, by 'gc-round-test-seam-drops-two-gates')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 591c40d63d48; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `f0c34bfdc8a1` and `3df78d649e91` (source commit `80b92717f469` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedMetadataStorage.cpp:367-440: runOneGcRoundForTest has no checkNotReadOnly or gc_enabled check (only checkOpAdmitted Admin); runGarbageCollectionRoundNow has both at :623-626. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 2–3 h + gates.
Assessment: size XS -> S, estimate 2–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Route the gtest seam through the production gates and pin both refusal codes.
Finding: Both release refs and HEAD bypass two gates in the test helper. Delegate to manual GC and assert each early refusal.
Remaining work: Have the void test helper discard the return from `runGarbageCollectionRoundNow` and correct its header comment and the production error-code comment. Preserve the pre-lock hook, second admission under the scheduler mutex, stable scheduler, and existing manual lease policy.
Links: No prerequisites or unblockers. CAS-1.2 concerns exposing scheduler intent, CAS-54 concerns stopping in-flight rounds, and CAS-55 concerns FSCK cancellation. Those changes are independent. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-203
---
<!-- COMMENTS:END -->
