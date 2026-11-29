---
id: CAS-234
title: "Split the ref ledger into smaller implementation units"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'confidence:solid'
  - 'origin:review'
  - 'complexity:epic'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
  - '26.6:out-by-freeze'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: chore
ordinal: 299000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Split the ref ledger into smaller units without changing its protocol.

**Why.** The ledger implementation is one large file, making changes harder to review.

**Goal.** Add equivalence tests, then move the code behind a thin facade.

**Details.**
- Historical count: 5,353 lines; the current file has 6,282 lines.
- `CA/Pool/CasRefLedger.cpp` was 5353 lines, the largest CA file. Roadmap §5: split into recovery/cache, append lane and wedge
- protocol, snapshot publisher, namespace lifecycle, and a thin facade, by moving code, not rewriting it.
- The ledger is the ref-safety core, so equivalence fences go in first.
- Provenance: BACKLOG/docs-and-cleanup.md#refactor-candidates-from-defects item 3 (CasRefLedger half) and roadmap §5; verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Equivalence tests for recovery, append and snapshot publication exist and pass before any code moves
- [ ] #2 `CasRefLedger` is a facade over the four units, and no protocol step or on-S3 format changes
- [ ] #3 The `CAS*` gtest gate and the ASan lane are green on the committed tree after the move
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

Identifier trace: the earliest docs mention of `CasRefLedger` is 2026-07-15 (416c982b5d6); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp is one file of 6002 lines (task said 5353); no CasRefLedger split units in Pool/. Changes: size large -> epic (XL): 6000-line safety-core file split under equivalence fences must be split into per-unit subtasks before work. Size: XL. Pointers stale: file is now 6002 lines.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 12–18 working days in slices.
Assessment: size XL, estimate 12–18 working days (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Divide the work into a baseline test milestone and four reviewable extractions that preserve one shared exact-life runtime.
Finding: Existing oracles pin replay, wedge and snapshot ordering. Four units still share one runtime and remount barrier.
Remaining work: First run and record the above fixtures on the pinned baseline. Add one deterministic cross-unit comparison through the normal Pool entry points, with a journal for exact keys, bodies and preconditions, pinned request ordering and a fresh recovery comparison. Exercise live creation, append ambiguity and same-key settlement, snapshot checkpoint refusal and retry, then remount or exact drop/rebirth while the old runtime is held.
Links: CAS-294 owns broader test seams. CAS-235 already moved mount runtime ownership but Pool still owns the ordering.
Owner questions: 1. Should AC2 accept a facade backed by separately compiled phases sharing its private runtime, or require separate component objects after the mechanical moves? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-234
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: The ref ledger is one large file (refactoring).
Exposure: Maintainers.
Fix: 12-18 working days.
Effect on this task: No 26.6 port; the extraction targets 26.8 forward.
---
<!-- COMMENTS:END -->
