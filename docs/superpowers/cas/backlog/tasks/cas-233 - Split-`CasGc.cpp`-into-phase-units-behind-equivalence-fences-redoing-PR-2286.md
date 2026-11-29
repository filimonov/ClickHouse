---
id: CAS-233
title: 'Split `CasGc.cpp` into phase units behind equivalence fences, redoing PR #2286'
status: To Do
assignee:
  - '@k-morozov'
created_date: '2026-07-13'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:large'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
milestone: m-4
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2286'
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: chore
ordinal: 298000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The GC implementation puts many phases in one large source file.

**Why.** The earlier review measured `CasGc.cpp` at 4861 lines and the fold at about 1,700 lines.

**Goal.** Extract phase units behind equivalence tests without changing the wire protocol.

**Details.**
- Current review: Gc/CasGc.cpp remains a large file containing orchestration and phase implementations; the recorded line count is historical.
- Correction: The line counts below are historical measurements, not current measurements.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `CA/Gc/CasGc.cpp` is 4861 lines (same on both branches): an 18-phase round in one file, the fold alone ~1,700 lines.
  - With `CasRefLedger.cpp` it is 17.2% of the 59,489 CA lines.
  - Roadmap §5: mechanical extraction of contiguous regions into explicit phase inputs/results and a durable cleanup queue; wire protocol untouched; no rewrite.
  - PR #2286 (open) is the earlier attempt; redo it on that basis.
  - Keep `Gc` as orchestration only.
  - CAS-29 (rounds in minutes) is rewriting the same phases now; land the split between its stages, not across them.
  - Provenance: BACKLOG/docs-and-cleanup.md#refactoring [refactor: CasGc split] and #refactor-candidates-from-defects item 3; verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Golden-output equivalence tests for the round phases exist and pass before any code moves
- [ ] #2 `CasGc.cpp` holds only round orchestration; scan, reachability, deletion, cursor and budget live in their own units
- [ ] #3 The `CAS*` gtest gate and the equivalence tests are green on the committed tree after the move, with no on-S3 format change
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
- First recorded: 2026-07-13 (45a6c8ee2b6, by 'refactor: CasGc split')

PR #2286 (open), branch cas/separate_phase_during_round, base antalya-26.6, +278/-209 in `CasGc.cpp`/`CasGc.h` only, no equivalence tests yet (AC #1).

2026-11-07 audit: https://github.com/Altinity/ClickHouse/pull/2286 was closed unmerged on 2026-09-28; no open PR.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGc.cpp is now 5663 lines (task says 4861); Gc/ has no phase units (scan/reachability/deletion/cursor/budget) split out. Changes: none. Pointers stale: 4861-line count (now 5663).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 8–12 working days.
Assessment: size L, estimate 8–12 working days (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Land a deterministic round-equivalence suite first and extract the current phase boundaries in small moves coordinated with CAS-29.
Finding: The old PR moved five helpers within one file. Current authority and unwind behavior need a pre-move equivalence fence.
Remaining work: First add `CASGCRoundEquivalence` fixtures on the unchanged implementation, using the in-memory store, fixed clocks and round hooks. Record deterministic logical I/O and order at the authority barriers, normalized phase rows and report values, exact durable state/seal/run/outcome/maintenance bytes, retained objects and errors. Normalize timestamps and concurrent I/O completion order only where order is immaterial.
Links: Coordinate with CAS-29.6 before changing cleanup inputs, CAS-29.1 before moving the revised hot scan, and CAS-29.10 before changing where the round budget is threaded. The equivalence suite and stable helper moves can land between those stages.
Owner questions: 1. Is the durable cleanup queue a separate follow-up covering hand-off and manifest obligations, or must the extraction wait for an approved queue design?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-233
---
<!-- COMMENTS:END -->
