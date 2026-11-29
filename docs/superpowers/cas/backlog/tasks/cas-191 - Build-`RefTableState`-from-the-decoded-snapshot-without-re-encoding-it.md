---
id: CAS-191
title: "Avoid encoding a decoded ref snapshot again"
status: To Do
assignee: []
created_date: '2026-07-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'area:gc'
  - 'confidence:solid'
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
  - 'estimate:2-3d'
dependencies: []
references:
  - R/Pool/CasRefProtocol.cpp
  - R/benchmarks/benchmark_cas_ref_protocol.cpp
priority: low
type: enhancement
ordinal: 248000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Recovery and garbage collection repeat work when loading a ref snapshot.

**Example.** A decoded snapshot is encoded and decoded again before building `RefTableState`.

**Goal.** Build state from validated snapshots without repeating the codec, while preserving validation.

**Details.**
- `stateFromSnapshot` (`R/Pool/CasRefProtocol.cpp:431-434`) encodes the snapshot and decodes it again as a hand-built defense, although `decodeRefTableSnapshot` already produces a validated value.
- Per-row size helpers then re-encode each row a third time. Measured estimate: a 2-3x cut of recovery and GC-rebuild decode time.
- Accept the validated-witness type instead of round-tripping.
- Provenance: BACKLOG/ref-protocol.md#ref-ledger-consult-followups-2026-07-21 (codec passes). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792 (encode at :433 there).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `stateFromSnapshot` performs no encode; recovery benchmarks show the saving
- [ ] #2 Existing snapshot corruption tests still reject the same inputs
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
First recorded: 2026-07-21 (cf79e86b970, by 'ref-ledger-consult-followups-2026-07-21')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefProtocol.cpp:504-507 stateFromSnapshot still calls encodeRefTableSnapshot then decodeRefTableSnapshot. Changes: none. Pointers stale: CasRefProtocol.cpp:431-434 now :504-507; benchmark path is ContentAddressed/benchmarks/benchmark_cas_ref_protocol.cpp, not R/benchmarks.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 d.
Assessment: size S -> M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Remove the duplicated codec pass from cold replay while preserving the validation and admission accounting it currently supplies.
Finding: Cold replay repeats the snapshot codec. Preserve canonical size, exact budgets and owner uniqueness when introducing a witness.
Remaining work: Add an immutable decoder-created snapshot witness to the checkpoint-to-builder path. Keep hand-built `replay` inputs validated through shared codec checks, including row kinds, strict order, ID, canonical names, manifest fields and the canonical-size limit. Keep the live state and owner-index checks in state construction and preserve the existing checkpoint-movement and corruption boundaries.
Links: No prerequisite. CAS-192 overlaps in fixtures and should isolate copy timing from construction. CAS-263 consumes the exact byte totals. Suitable as its own performance change after the gates, outside a stabilization PR.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-191
---
<!-- COMMENTS:END -->
