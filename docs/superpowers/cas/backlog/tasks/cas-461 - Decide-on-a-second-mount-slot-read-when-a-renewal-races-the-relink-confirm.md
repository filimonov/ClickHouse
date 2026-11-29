---
id: CAS-461
title: Measure relink refusals caused by lease renewal
status: To Do
assignee: []
created_date: '2026-11-11 17:33'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'complexity:small'
  - 'risk:low'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies:
  - CAS-365
priority: low
type: task
ordinal: 565000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure how often a lease renewal makes a relink confirmation return `Unknown`. Decide whether to read the mount slot again.

**Why.** A safe refusal can make a replica use a slower fetch path. The existing tests observed no such refusals.

**Goal.** Measure a workload with overlapping renewals and confirms. Record the decision and extend the model before any second-read change.

**Details.**
- The relink confirm reads the mount slot once after the ledger snapshot and then checks the body against the ownership the mount holds. The read and the check are two steps. A renewal that commits between them changes the slot ETag and ends its attempt, so the check refuses and the confirm answers `Unknown` on a healthy mount. The refusal is safe: it increments `CASRelinkConfirmRefusedSlotMoved` and the receiver falls back as for any `Unknown`. The window is one request round trip per renewal.
- Decide from the measured rate whether the confirm should read the slot a second time when the first check fails and the ownership moved in between. A second read changes the modelled fix (`CaRelinkConfirmCore_fix_a`), so the model must be extended before the code changes.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The rate of `CASRelinkConfirmRefusedSlotMoved` per confirm is measured on `test_cas_replicated_relink` and `test_cas_gcs_relink_liveness`
- [ ] #2 A decision is recorded: keep one read, or add a re-read with the model extended first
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
Measured 2026-11-12 on `fa1b89d1529` (branch `fix/antalya-26.8/cas-late-request-audit-bundle`): `CASRelinkConfirmRefusedSlotMoved` is 0 of 21 confirms in `test_cas_replicated_relink` and 0 of 160 in `test_cas_gcs_relink_liveness`. `CASRelinkConfirmRefusedSlotUnreadable` is 0 in both. Mount renewals ran at the cadence the modules configure. A load built to make renewals overlap confirms was not run, so acceptance #1 has a first data point and stays open. Report: `docs/superpowers/reports/2026-11-11-cas-pr2-late-request-audit-bundle-measurements.md`, section Relink integration modules.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Rate data on the late-request bundle head: `CASRelinkConfirmRefusedSlotMoved` 0 of 21 and 0 of 160. Not repeated on `44fc40023c1`; no decision yet.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: CASRelinkConfirmRefusedSlotMoved exists (Pool/CasPool.cpp, gtest_cas_confirm_exact_ref.cpp); task notes record 0/21 and 0/160 confirms and AC1 and AC2 still open. Changes: type feature -> task: a measurement plus a recorded decision, no code change decided. Links: first data point 2026-11-12 on fa1b89d1529; not repeated on 44fc40023c1; overlap-load run not done.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3.5–5.5 h measurement.
Assessment: size S, estimate 3.5–5.5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: needs owner decision: Keep the one-read peer confirm on the available evidence and agree on a cost threshold before commissioning an overlap run or changing the protocol.
Finding: Peer confirm still uses one read. Local copies already repeat the full check, and both paths increment SlotMoved.
Remaining work: Prefer recording the one-read policy. If the owner wants a current-rate check, repeat both named modules and a workload that demonstrably overlaps real renewals with peer confirms. Capture deltas only during the peer workload or tag the call path, since local copies also increment the numerator. Report peer attempts, ledger-positive attempts, own-renewal misses, genuine ownership refusals and receiver queue delays.
Links: Uses the CAS-365 slot proof and overlaps CAS-170.3 on refusal attribution. Share measurement work where practical. No stabilization code commit is justified by current data.
Owner questions: 1. Keep one read and close on the archived measurements, or require a controlled overlap run and set the peer retry-rate or queue-delay threshold that would justify a second read?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-461
---
<!-- COMMENTS:END -->
