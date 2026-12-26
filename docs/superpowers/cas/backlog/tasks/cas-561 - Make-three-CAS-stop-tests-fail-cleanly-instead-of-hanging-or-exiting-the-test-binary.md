---
id: CAS-561
title: Make CAS stop tests fail cleanly
status: Done
assignee: []
created_date: '2026-11-27 00:35'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
  - >-
    /home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5rest-report.md
priority: low
type: chore
ordinal: 666000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Tests for stopping CAS can hang or report a false failure.

**Why.** A blocked test can hide later test results.

**Goal.** Make failures bounded and release all test workers.

**Details.**

- Three unit tests added with PR 2970 can hang or end the gtest process when the behaviour they check regresses, or fail on a correct implementation:
- `src/Disks/tests/gtest_cas_ref_lane_exception_safety.cpp`, the wake-on-erase test: if the remover exits before closing admission, the setup spin never ends; a fatal assertion with the follower still joinable terminates the binary; on the timeout branch the detached remover keeps hooks that borrow stack variables and can call them after the test returns.
- `src/Disks/tests/gtest_cas_owner_stop.cpp`, the no-owner wait test: `EXPECT_LE(evaluations, 2)` rejects a spurious wakeup that a correct condition variable may produce.
- The shared-flush watchdog tests: an unbounded `get` after a failed expectation and a joinable thread unwound by a fatal assertion.
- Consequence: a regression shows up as a hung or killed test binary, which hides every later test, or as a false failure.
- Fix direction: bound the setup waits as well as completion; release and join every worker on failure, or run the liveness case in a timed subprocess; check wait readiness without counting wakeups.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (backlog, two test minors), `AB-FINAL-REVIEW-r6-sol.md` (backlog, test) and `/home/mfilimonov/workspace/ClickHouse/cas-pr1/.superpowers/sdd/PLAN-STOP-WL/r5rest-report.md` (skipped unit half of the harness item).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 With the wake-on-erase notification removed on purpose, the test fails within its bound and the binary runs the next test
- [ ] #2 The no-owner wait test passes when the condition variable wakes spuriously several times
- [ ] #3 No test in these suites unwinds a joinable `std::thread` or leaves a detached thread holding stack references
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: looked at for the stabilization batch 6 and not taken: the proposed test cleanup races the worker threads on the hook objects and its wake count is not deterministic; needs a staged cleanup and an acknowledged handshake. Details: tmp/stab/batch-06/SPEC.md (Dropped from the batch) and SPEC-REVIEW-r1-sol.md, SPEC-REVIEW-r2-sol.md.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (24906279baa5). With the notification removed the test fails within its bound and the next test runs. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
