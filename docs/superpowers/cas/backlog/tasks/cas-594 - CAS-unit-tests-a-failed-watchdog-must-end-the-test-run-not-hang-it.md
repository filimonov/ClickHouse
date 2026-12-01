---
id: CAS-594
title: 'CAS unit tests: a failed watchdog must end the test run, not hang it'
status: Done
assignee: []
created_date: '2026-11-30 20:18'
updated_date: '2026-12-01 06:27'
labels:
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'origin:review'
  - 'user-impact:none'
dependencies: []
priority: low
ordinal: 699000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** CAS unit tests that drive threads check a future with a watchdog and then wait for the same thread with no bound. When the watchdog fires, the test reports a failure and the process hangs.

**Why.** A real regression then looks like a hang. Locally the run sits silent until someone kills it. In CI all unit tests run in one process under one 90 minute limit (`ci/jobs/unit_tests_job.py`): the hang eats the rest of it, the tests after it do not run, and the report says the job timed out in place of the test's name.

**Example.** `EXPECT_EQ(leader.wait_for(KILL_WATCHDOG), std::future_status::ready)` followed by `leader.get()` and `leader_thread.join()` in `runKilledLeaderChunk` (`src/Disks/tests/gtest_cas_ref_chunked_flush.cpp`). On 2026-11-30 a failing version of `KilledLeaderQueryIsCancelledAgainAfterAThrowingFlush` printed two failures and then blocked for 10 minutes until the process was killed by hand.

**Goal.** When a watchdog expires, the test prints which wait expired and the process exits at once.

**Details.**
- A thread cannot be stopped from outside, so the only honest outcome of an expired watchdog is to end the process with a message (the CI job runs under gdb and prints the stacks of all threads).
- Shape: one helper in a shared test header (for example next to `src/Disks/tests/cas_killable_query.h`), "wait for the future or abort with this message", used in place of the `EXPECT_EQ(... wait_for ...)` plus unbounded `get` / `join` pair. The same for `AppendCaller`'s destructor, which joins a possibly blocked thread.
- Size: the pattern `std::future_status::ready` occurs 26 times in `gtest_cas_ref_chunked_flush.cpp` and 115 times in 20 `gtest_cas_*.cpp` files. Helper about 15 lines; this one file about 40 changed lines; all files about 150, mechanical.
- Order: this file first (it is the one that hung), the rest when those tests are next touched.
- Ending the process also ends the tests after it; with a hang they do not run either.
- Found by the review of the stored-cause fix (pull request 2974, commit `8369d42aab3f`); not taken there because the pattern is older than that change. Evidence: `tmp/stored-cause-fix/SOL-REVIEW.md` item 5 and `SOL-RECHECK.md` item 5 in the cas-pr1 worktree.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An expired watchdog in `gtest_cas_ref_chunked_flush.cpp` ends the process with the name of the wait within seconds (shown by a test build with a forced hang)
- [ ] #2 No unbounded `get` or `join` follows a watchdog check in that file
- [ ] #3 The helper is shared, and the other `gtest_cas_*.cpp` files are converted or listed as remaining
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 38bc45993838; not pushed yet. Spec and reviews: tmp/stab/batch-06/.
<!-- SECTION:NOTES:END -->
