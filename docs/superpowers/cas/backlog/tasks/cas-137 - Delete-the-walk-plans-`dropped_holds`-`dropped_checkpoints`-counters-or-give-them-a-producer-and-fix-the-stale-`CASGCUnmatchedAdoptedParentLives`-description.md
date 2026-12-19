---
id: CAS-137
title: Correct the unmatched GC parent metric description
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-19 00:15'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'complexity:trivial'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.h
  - src/Common/ProfileEvents.cpp
priority: low
type: chore
ordinal: 179000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A GC metric tells operators to look for log messages that do not exist.

**Example.** `CASGCUnmatchedAdoptedParentLives` promises an exact physical life ID in a log for each drop. The code counts each drop without logging it.

**Goal.** Make the metric and published reference describe the actual count and its limits.

**Details.**
- Current evidence: `src/Common/ProfileEvents.cpp:987` promises logging; `Gc/CasGc.cpp:329-335` counts without logging.
- The dead counters have already been removed on this branch.
- 26.6: wording and release-only fields stay as shipped (release freeze).
- Historical account and provenance:
  - Earlier, `buildRefWalkPlan` counted `dropped_holds` and `dropped_checkpoints` when `RefScanSummary::holds` or `::checkpoint_observations` name a life the catalog cut lacks (`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp:242-260`).
  - Nothing in production filled those two maps (`Gc/CasGc.h:239-240`), so both counters (`CasGc.h:322-323,338-339`) were always zero and nothing read them.
  - A lost hold travels in the adopted parent rows and is counted as `dropped_parent_rows`.
  - The `CASGCUnmatchedAdoptedParentLives` description (`src/Common/ProfileEvents.cpp:927`) says each drop "is logged with its exact physical life id".
  - `4d40d453347` removed that warning, and the code comment says "counted, not narrated" (`CasGc.cpp:216-225`).
  - Provenance: BACKLOG/gc.md#refplan-dead-drop-counters (2031-triage CAS-096).
  - `4d40d453347` is on cas-gc-rebuild only; on altinity/antalya-26.6 check whether the warning is still there before editing the description.
  - Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
  - On 2026-11-21: The dropped_holds/dropped_checkpoints counters are already gone from the branch.
  - Remaining scope: correct the CASGCUnmatchedAdoptedParentLives description (Common/ProfileEvents.cpp:986) to say the drop is counted, not logged (one-line edit).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The two maps and counters are removed on the 26.8 branch.
- [ ] #2 The ProfileEvent description matches the code on the 26.8 branch.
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
- First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-096')

2026-12-01: the criteria cover the 26.8 branch only; 26.6 wording stays as shipped (release freeze).

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 8755fc25888c; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The `CASGCUnmatchedAdoptedParentLives` event was removed by PR 3122. Source commit `b6edbe93515c` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: grep dropped_holds|dropped_checkpoints in cas-pr1 src: no hits (counters removed, AC #1 done). Common/ProfileEvents.cpp:986 CASGCUnmatchedAdoptedParentLives still says each occurrence 'is logged with its exact physical life id', while Gc/CasGc.cpp:316 says 'counted, not narrated' (AC #2 open). Changes: size small -> trivial (XS): one description string remains; description: Update paragraph appended. Size: XS. Pointers stale: CasGc.cpp:242-260, CasGc.h:239-240/322-339 and ProfileEvents.cpp:927 moved or removed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: XS (unchanged). Estimate: 35–55 min + gates.
Assessment: size XS, estimate 35–55 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct the event text and published reference on intent HEAD and track any release-line cleanup separately.
Finding: Intent HEAD removed the dead fields. All three refs still promise per-life logging in the event and published reference.
Remaining work: Change the event and reference together. Describe a parent ref-life row without an admitted match in the post-LIST catalog plan. Explain that a completed removal can leave such a row in the previous seal and that the count alone cannot distinguish retirement from unexplained disappearance. Keep the event identity, phase count and catalog admission invariant.
Links: CAS-2 overlaps the event and reader audit. No prerequisite or unblock. The wording correction fits one stabilization commit.
Owner questions: 1. Do maintained release lines get the wording correction only, or should the test-only fields be removed there as well?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-137
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: An event description points to a missing log message.
Exposure: Operators.
Fix: Under 1 h.
Effect on this task: The release-line wording cleanup is dropped for 26.6; the task continues for 26.8.
---
<!-- COMMENTS:END -->
