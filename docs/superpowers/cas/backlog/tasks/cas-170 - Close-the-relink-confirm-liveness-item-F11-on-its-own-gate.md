---
id: CAS-170
title: Run the remaining relink-confirm liveness soak
status: To Do
assignee: []
created_date: '2026-09-02'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:replication'
  - 'area:gcs'
  - 'area:soak'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - tests/integration/test_cas_gcs_relink_liveness/test.py
  - 'https://github.com/Altinity/ClickHouse/issues/2310'
documentation:
  - docs/superpowers/cas/2026-09-04-gcs-soak-15min.md
  - docs/superpowers/models/CaRelinkConfirmCore_RESULTS.md
priority: high
type: task
ordinal: 216000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The relink-confirm fix has passed targeted checks, but its long-running GCS gate is incomplete.

**Why.** The 2026-09-04 15-minute soak passed correctness but exited 1 on the harness fixpoint bound.

**Goal.** Run the phase-3 fault soak and the two-hour closing soak.

**Details.**
- Two replicas starved each other on relink confirm on a slow control plane (data divergence, not data loss).
The fix (rule 3 of `CasRefLedger::confirmExactRef` refuses only for a queued or carved mutation of the exact ref, via `MutationScope`) is in: `a43e2ef89d3`, `f4c87d0a6d8`, `b400b8c467e` on cas-gc-rebuild; `5740d2a2953` + `bf77615fe0a` on antalya-26.6; released in `26.6.4.20001.altinityantalya`.
Validated by `CaRelinkConfirmCore.tla` under all sabotage flags, the `CAS*` gtests (`gtest_cas_confirm_exact_ref.cpp`), `tests/integration/test_cas_gcs_relink_liveness`, and issue #2310 (closed 2026-09-25).
What is not done is the item's own gate: a clean phase-3 GCS soak with all four chaos faults fired, then a two-hour closing soak.
The 2026-09-04 15-minute GCS soak (binary `03ccdd795d9`, contains the fix) passed correctness but exited 1 on the harness fixpoint bound and recorded no confirm counters.
Operational workaround today: alternate `SYSTEM STOP FETCHES` on one replica while the other drains, then swap.

- Provenance: BACKLOG/gcs.md#relink-confirm-lane-livelock. Design and plan deleted in 05b2a33ff32 (landed). Verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every subtask is Done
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
First recorded: 2026-09-02 (d1c0b90c697, by 'relink-confirm-lane-livelock')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: AC1 is 'every subtask Done'; children CAS-170.1, 170.2 are To Do (also 170.3, 170.4 exist). Changes: none. Links: parent of CAS-170.1, 170.2, 170.3, 170.4.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–5 days after CAS-93.
Assessment: size M, estimate 3–5 days (bucket 1w), complexity medium, risk low, certainty high.
Recommendation: schedule: Finish the harness prerequisite and run the short fresh-prefix GCS gate before the two-hour closing soak.
Finding: Ref-scoped confirmation shipped. All 230 historical relinks preceded the only completed fault, so the live gate is open.
Remaining work: Resolve CAS-93 first. The interval-based bound is still in `utils/ca-soak/soak/checker.py:119–134,577–602`. The phase clock is wall time, checkpoints block new faults, and the timeline stops the chaos runner at its deadline (`soak/run.py:1210–1231,1531–1546,1662–1677,1719–1749,1796–1802`). Use a clean prefix and verify schedule completion by fault identity, including a single-replica freeze that actually loses authority and remounts.
Links: CAS-170.1 follows CAS-93 and gates CAS-170.2 and CAS-170.3. CAS-170.4 can proceed independently. CAS-2 overlaps the event consolidation, CAS-123 owns receiver-side attribution, and CAS-365/CAS-461 affect the slot stage the run now exercises.
Owner questions: 1. Which binary must pass the closing GCS gate, current delivery only or current delivery and 26.6? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-170
---
<!-- COMMENTS:END -->
