---
id: CAS-70
title: "Finish the phase A hot-key lane follow-ups"
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.cpp
  - src/Disks/tests/gtest_cas_hot_keys.cpp
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
  - docs/superpowers/plans/2026-09-04-cas-hot-key-lane-phase-a.md
  - docs/superpowers/cas/2026-09-04-hot-key-lane-phase-a-rulings.md
  - docs/superpowers/cas/2026-09-04-ref-catalog-starvation-rca.md
priority: medium
type: chore
ordinal: 84000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The remaining review work for the hot-key write lane has not been resolved.

**Why.** The phase A measurement needed to decide phase B is still open.

**Goal.** Complete or explicitly drop each follow-up with a reason.

**Details.**
- The hot-key lane (`R/Backend/CasHotKeys.{h,cpp}`, `4ec755474fb`) serializes a process's own writes to hot control objects; it fixed the `ref_catalog` starvation on the CA-s3 stateless lane (`CREATE TABLE` gave up after 78.9 s) and is on both branches since 2026-09-05.
- Its reviews originally deferred a sanitizer run, the acceptance measurement (the gate for phase B), one observability counter, a reentrancy guard, and a set of hygiene and test-strength items.
- None blocked the merge.
- The subtasks carry them.
- Two items of the lane's `task-1-review.md` were thought lost with the SDD workspace.
- They were recovered and filed as CAS-81 and CAS-82.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-a-followups (alias #ref-catalog-cas-starvation).
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every subtask is Done or explicitly dropped with a reason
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
Correction (post-import review): the two task-1-review.md items previously called lost were recovered from tmp/task-1-review.md and imported as CAS-81 (spec overstates hot-key-lane coverage) and CAS-82 (flat conflict pause raises the request ceiling on five off-lane read-modify-write sites).

First recorded: 2026-09-04 (16fd9bc01cd, by 'hot-key-lane-phase-a-followups')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: umbrella: children CAS-70.1 to 70.6 all exist and are To Do (grep of parent_task_id over tasks/ and completed/). Changes: none. Links: children CAS-70.1 .. CAS-70.6.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–5 working days.
Assessment: size M, estimate 4–5 working days (bucket 1w), complexity medium, risk low, certainty high.
Recommendation: schedule: Record the existing ASan evidence, land the catalog pause counters, and resolve the remaining children individually.
Finding: Archived ASan passed the death test and all 15 lane tests. Phase B still lacks a matched run and per-submission p90.
Remaining work: Close CAS-70.1 after adding the archive to the phase-A plan. In CAS-70.2, force clean and settled faults in `gtest_cas_ref_catalog.cpp`, check exact counter deltas and include the single-attempt control. Then qualify CAS-70.3 with per-submission queue/hold and write timing, abandoned-ticket outcomes, exact catalog-key wire counts, and matched 10-minute parallel CAS S3 runs.
Links: CAS-70.1 through CAS-70.6 are the formal children. CAS-70.2 precedes CAS-70.3, which gates CAS-71, CAS-71.2 and CAS-71.3. CAS-81 and CAS-82 were recovered and filed separately. CAS-71.4 and CAS-321.3 share the GC off-lane boundary.
Owner questions: 1. Is the matched stateless measurement needed for a phase-B decision in this release, or should phase B remain deferred and the experiment be scheduled with it?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-70
---
<!-- COMMENTS:END -->
