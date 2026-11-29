---
id: CAS-71.3
title: "Measure and reduce GCS hot-key throttling"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:gcs'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'needs:decision'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
milestone: m-6
dependencies:
  - CAS-167
  - CAS-70.3
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasHotKeys.cpp
  - docs/superpowers/cas/BACKLOG/gcs.md#gcs-hot-control-keys-429
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
parent_task_id: CAS-71
priority: medium
type: feature
ordinal: 94000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GCS can throttle repeated writes to the same control object. Concurrent CAS operations may slow down or fail.

**Example.** A busy `ref_catalog` key can receive `429 SlowDown` responses.

**Goal.** Measure the current workload and pace writes if the gate justifies it.

**Details.**
- GCS answers `429 SlowDown` above about one mutation per second per object; `ref_catalog` and `_ckpt` were named as hot keys; PR 2831 changed checkpoint writes as noted below.
  Gate: the 429/`SlowDown` count on the catalog key over the parallel stateless suite on the `gcs` lane after phase A (owner: "GCS will say if we are too fast").
  Design (spec rev.26, INV-HK9, tests 17-18): `write_spacing_ms` constructor argument (`Pool` passes 1000 on `Generation`, 0 elsewhere); `Lane::last_write_end_ms` set by a no-throw guard; before the write, `op.pause` the smaller of the remainder and the leader's window; erase a lane only when its queue is empty and its last write is older than the interval. `BACKLOG/gcs.md#gcs-hot-control-keys-429` proposes a narrower `_ckpt` coalescing (A1); reconcile the two before starting either.

- Provenance: BACKLOG/performance.md#hot-key-lane-phase-b item 2. Verified 2026-09-26 against 59494ebf366.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The gate measurement is recorded; if it is a go, spec tests 17 and 18 pass
- [ ] #2 On the `gcs` lane the catalog key shows no `429` over the parallel stateless suite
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
First recorded: 2026-09-26 (b1c34d03479, by 'hot-key-lane-phase-b item 2')

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit 18be198c7ab: an append is one `_log` create; `_ckpt` is written only at creation and by snapshot publication. The premise "an append is 4 requests" no longer holds. This task applies to the catalog and `gc/state` keys.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1: write_spacing_ms and last_write_end_ms absent from Backend/CasHotKeys.* and Pool/*.cpp (grep empty); the gate measurement still needs a real GCS run (CAS-172 family). Changes: impact:availability. Owner question: Is the 429 gate on the GCS catalog key a go (measure over the parallel stateless suite on the gcs lane), or is a narrower _ckpt coalescing (BACKLOG gcs.md A1) preferred?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–4 days if go.
Assessment: size M, estimate 3–4 days (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: schedule: Measure catalog throttling and DDL completion on current real GCS before committing to a one-second delay.
Finding: Only catalog updates use the lane. The old GCS run hit 429, and current pacing has no live gate result.
Remaining work: Run the current real-GCS parallel stateless baseline with the same workers, dialect, build, prefix topology and window as the paced candidate. Capture HTTP 429 by exact key and sender, wire attempts, completed DDL, queue latency and deadline failures. Match exposure at comparable offered load and require actual catalog traffic before crediting zero 429. On a go, pass 1000 ms for `Generation` at pool construction, zero elsewhere.
Links: CAS-71 parent. CAS-70.3 provides a queue measurement method and runs a different backend; CAS-172 is the live qualification umbrella, CAS-169 overlaps status/key attribution.
Owner questions: 1. Is the qualification target current 26.8 only, or should 26.6 get its own catalog/checkpoint baseline? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-71.3
---
<!-- COMMENTS:END -->
