---
id: CAS-82
title: >-
  Bound the request ceiling of the flat conflict pause on the five
  read-modify-write sites off the hot-key lane
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-27 00:29'
labels:
  - 'area:backend'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:review'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-medium'
  - 'difficulty:medium'
  - 'estimate:1w'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRetry.cpp
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
priority: medium
type: task
ordinal: 107000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`Retry::conflictBackoff` / `pauseForConflict` (`CasRequests.cpp`, the ternary in `readModifyWrite` and `readModifyWriteOnPresence`) pause a clean conflict for a flat mean 100 ms that never grows, so a 90-second `standard` call against a contended key can iterate on the order of 900 times (conditional PUT + resolve read each); the previous growing schedule saturated at 2500 ms and bounded the same call to about 40 iterations. Intended for the catalog key, which the hot-key lane now serialises; `PoolMeta::admitOrValidate`, `publishCkpt`, `allocateWriterEpoch`, `computeHeartbeatFloor` and `Gc::acquireOrRenewLease` inherit the flat pace without the lane. If any is contended by more than a handful of writers the request count shows it (hot-key lane task-1 review, item 5).

Provenance: tmp/task-1-review.md item 5 (hot-key lane task 1 review, 2026-09-04); untracked until this migration.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with N>8 writers on one off-lane key measures requests per call under the flat pause and records the number
- [ ] #2 Either the five sites get a growing or lane-backed pace, or the measurement shows the ceiling is acceptable and the decision is recorded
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

Identifier trace: the earliest docs mention of `standard` is 2026-06-07 (996d156fdfb); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 replaces the time ceiling with a count. The read-modify-write loops in `CasRequests.cpp` end after `kCasMaxDecisions` (100) decisions with `NETWORK_ERROR` "did not converge" (`Backend/CasRetry.h`); there is no shared 90 s deadline, each request binds its own window. The ceiling per call is therefore about 100 conditional `PUT`s plus their settling reads and up to 100 flat pauses of 0-200 ms, whatever the window. AC1's measurement still decides whether 100 is acceptable for the five off-lane sites; the description's "about 900 iterations in 90 s" no longer applies.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 CasRetry.h:53 conflictBackoff() = backoff(1), still the flat pace used by pauseForConflict (CasRequests.cpp:947, call sites :1228 :1285); no measurement test found. Changes: impact:cost. Pointers stale: readModifyWrite call sites now at CasRequests.cpp:1228 and :1285. Would settle it: the N>8 writers request-count measurement (AC1) has not been run.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (medium), unchanged: the default flat pacing is live, and the existing tests do not measure per-call amplification with many writers.
Size: M (unchanged). Estimate: 3–4 days + CI if changed.
Assessment: size M, estimate 3–4 days (bucket 1w), complexity medium, risk medium, certainty medium.
Recommendation: schedule: Measure an off-lane epoch key before choosing a targeted request bound or extending the lane.
Finding: Flat 0–200 ms jitter remains on seven direct RMW sites. Current tests cover pacing or deadlines, not N>8 request amplification.
Remaining work: Start with 9–16 independently admitted writers contending on an existing epoch key, with a controlled first overlap. Count per-call exact GET/HEAD, conditional PUT, conflicts, physical attempts, settlement and outcomes, and report latency and aggregate peak per-key rate. Check unique monotonic epoch allocations and include a forced repeated-loss case separate from representative contention.
Links: No hard dependency. CAS-81 is the matching documentation inventory, under the CAS-70 review umbrella. CAS-70.3 and CAS-71.3 share rate-measurement context for lane work. CAS-167 is the legacy per-append checkpoint issue.
Owner questions: 1. If amplification is material, should the decision gate use a provider-specific per-key peak rate or a portable per-call request maximum with an explicit control-plane latency budget?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-82
---
<!-- COMMENTS:END -->
