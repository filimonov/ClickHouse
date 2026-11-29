---
id: CAS-538
title: "Investigate janitor test failures on a slow ASan shard"
status: To Do
assignee: []
created_date: '2026-11-24 15:39'
labels:
  - 'user-impact:none'
dependencies: []
ordinal: 643000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Investigate two janitor integration test failures on an ASan shard.

**Why.** The store stopped answering for minutes, so the test results do not identify the cause.

**Goal.** Find whether the store or the test caused the failures.

**Details.**
- PR 2941 at 96d217db629, 'Integration tests (amd_asan_ubsan, db disk, old analyzer, 3/8)' (tmp/intents/ci-20261124/INTEG-TRIAGE.md): the job hit its 9000 s limit (29 tests not run; the shard ran 1.9x slower than on 939a6bde149). `test_cas_janitor_drain`[`cas_batch`]: two deleting janitor rounds instead of one: every RustFS batch delete hit the 5 s timeout and was retried, round 1 passed the 20 s janitor budget (`kJanitorBudgetMs`, CasGc.cpp:108). `test_cas_janitor_drain`[`cas_small_chunk`]: `SYSTEM CAS GC RUN` failed with `NETWORK_ERROR` after 18 attempts: LIST of blob-intents/ timed out at 5 s for 2 minutes.
- No sanitizer report; the other 7 shards passed.
- Open: these two tests were 2.4x slower beyond the host factor; why the store was silent is not known; same family as the soak's DeleteObjects timeouts (1.13 per minute, independent of builds on the host).
- Check the same shard on head 41f7c4935be; if it fails on a healthy runner the test needs changing, not the GC.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
