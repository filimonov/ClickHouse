---
id: CAS-583
title: Prevent time-zone lookups from blocking S3 writes
status: To Do
assignee: []
created_date: '2026-11-28 23:58'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
dependencies: []
priority: medium
ordinal: 688000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A query that loads many time zones can block S3 writes and lease renewal.

**Example.** Two `CREATE TABLE` statements failed after writes stopped for about 23 seconds in an MSan run.

**Goal.** Keep time-zone lookup from delaying lease renewal and other S3 writes.

**Details.**
- CI evidence: PR 2974, commit 7e25d52e212, job 'Stateless tests (amd_msan, `cas s3 storage`, parallel, 4/6)': two `CREATE TABLE` statements failed with `CAS request did not complete (read of cas_s3/cas/ref_catalog: no lease budget for one more request)`.
- Root cause (tmp/ci-2974/r2/RCA-no-lease-budget.md): for about 23 s all S3 PUTs stood still. 38 threads, the mount lease renewer among them, waited in `std::mutex::lock` from the `LogSeriesLimiter` constructor (reached from the `WriteBufferFromS3` constructor).
- That constructor calls `DateLUT::instance` while holding its mutex (src/Common/LoggingHelpers.cpp); with `session_timezone` set, `DateLUT::getImplementation` takes the `DateLUT` mutex on every call and builds a `DateLUTImpl` under it for a new zone (`src/Common/DateLUT.cpp`).
- Test `01252_weird_time_zone` builds about 600 zone tables, slow under MSan.
- The lease was not lost (the budget gate refused requests in time, which is the intended reaction), but any query that touches many time zones can freeze all object-storage writes of the server for its duration; on a release build the window is shorter, not absent.
- Not caused by the upload guard: the same stall is on the base (96 s for that test on the previous head).
- Options: move `DateLUT::instance` out of the `LogSeriesLimiter` lock or make the `DateLUT` lookup of an existing zone lock-free (upstream code: consult first, candidate for an upstream fix); or keep the lease renewal request off process-global locks; as a stopgap tag 01252 out of the sanitizer CAS lanes.
- Not established: which thread held the limiter's mutex (inferred from stack tops), and why the convoy lifted when it did.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A query that builds many time-zone tables does not delay the mount lease renewal or other S3 writes
- [ ] #2 The MSan cas s3 stateless lane does not fail with 'no lease budget' because of 01252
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
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `LogSeriesLimiter` ctor holds `mutex` (`Common/LoggingHelpers.cpp:101`) while `DateLUT::instance()` runs (`:129-130`); `DateLUT::getImplementation` locks `mutex` (`Common/DateLUT.cpp:204`). Left: Fix (upstream code: consult first) or tag 01252 out of the sanitizer CAS lanes. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->
