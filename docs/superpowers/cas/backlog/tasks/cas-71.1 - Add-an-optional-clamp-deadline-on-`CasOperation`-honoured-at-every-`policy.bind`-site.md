---
id: CAS-71.1
title: >-
  Add an optional clamp deadline on `CasOperation` honoured at every
  `policy.bind` site
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-27 00:28'
labels:
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:protocol'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-69
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.h
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
parent_task_id: CAS-71
priority: low
type: feature
ordinal: 92000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Reads nested inside a lane hold run under their own policy and can outlive the holder's window.
Design (spec rev.26): one optional clamp deadline on `CasOperation`, honoured as a minimum at its twelve `policy.bind` sites, set by the lane for the hold and by a leader for a member's `decide`, cleared after; a read the clamp refuses gives up as at its own deadline with `GaveUp::Source::Policy`.
Required by combining and by the GC erase in the lane; for phase A the caller-side freeze (`drop-namespace-freeze-policy`) is enough.

Provenance: BACKLOG/performance.md#hot-key-lane-phase-b item 3. Verified 2026-09-26 against 59494ebf366.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every `policy.bind` site honours the clamp; a gtest shows a nested read inside a hold gives up at the clamp with `Source::Policy`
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
First recorded: 2026-09-26 (b1c34d03479, by 'hot-key-lane-phase-b item 3')

2026-10-08: deferred by the owner with CAS-343. The transport wall-clock deadline (series item 17b) is not being done now; `cas_request_deadline_ms` does not exist.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Backend/CasRequests.h has no clamp deadline; task note (2026-10-08) records the owner deferral; dependency CAS-69 not checked. Changes: none. Links: deferred by the owner 2026-10-08 together with CAS-343; status looks stale since 2026-10-08 is deliberate (deferral). Would settle it: status of CAS-69 (declared dependency).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: The generic clamp is absent and the declared phase-A dependency shipped on 26.8.
Size: M (unchanged). Estimate: 12–18 h.
Assessment: size M, estimate 12–18 h (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: defer: Keep the owner’s October 8 deferral until a measured phase-B change needs the generic clamp.
Finding: CAS-69 shipped on 26.8. The generic clamp is still absent at fourteen engine binds plus the lane bind.
Remaining work: Put one clamp-aware bind on `CasOperation` and route the engine and lane through it. Take the minimum with any active outer clamp and restore the prior state on normal return and exceptions. Install the holder’s policy deadline for its entire hold, and once combining exists install the applicable cap on each member’s own operation while its callback runs. Preserve an earlier lease bound and live-fence priority.
Links: CAS-69 prerequisite shipped on 26.8. CAS-71.2 needs member clamping after its CAS-70.3 measurement gate. CAS-71.4/CAS-321.3 can freeze a known GC probe policy explicitly. CAS-343 is the independent transport deadline.
Owner questions: 1. Keep the generic clamp deferred until combining is approved, or schedule it once a second production callback needs a shared hold deadline?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-71.1
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed as obsolete, not done. PR https://github.com/Altinity/ClickHouse/pull/2970 makes a deadline shared between the requests of one loop the wrong design: every request binds its own `cas_request_window_ms` window, and a loop ends on a count or an owner's stop (`Retry` doc comment in `Backend/CasRetry.h`). A lane clamp honoured by nested reads is such a shared deadline. The hot-key lane already follows the new rule: the queue wait ends at the window of `policy` taken at entry, and the base read and the write each bind their own (`CasHotKeys::submit`). `CasOperation::freeze` and `Retry::asSingleAttempt` are removed. The only cross-request bound left is `Retry::outside_cap_ms`, set through `cappedAt` by a caller with its own deadline (an offline tool's `--timeout`), never by a loop. Accepted cost: a nested read inside a hold can run its own full window.
<!-- SECTION:FINAL_SUMMARY:END -->
