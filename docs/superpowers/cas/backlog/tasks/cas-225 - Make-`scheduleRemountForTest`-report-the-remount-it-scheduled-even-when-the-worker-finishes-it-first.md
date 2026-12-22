---
id: CAS-225
title: Make the remount test helper report its own request
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:mounts'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp
  - src/Disks/tests/gtest_cas_pool.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2300'
priority: medium
type: bug
ordinal: 283000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Fix the return value of the remount test helper.

**Why.** A fast worker can finish a successful remount before the helper checks for pending work.

**Goal.** Report whether this request was accepted, even if the worker finishes immediately.

**Details.**
- `CasMountRuntime::scheduleRemountForTest` (`CA/Pool/CasMountRuntime.cpp:1080-1085`) calls `scheduleRemount`, then re-takes `driver_mutex` to compute `remount_requested_generation > remount_handled_generation`.
  The worker can finish the whole remount in between, so the seam returns `false` for a remount that succeeded.
  Seen as a TSan unit-test flake (PR #2300 CI triage);
  seven asserts in `T/gtest_cas_pool.cpp` depend on it (`:1739`, `:2825`, `:4090`, `:4145`, `:4222`, `:4268`, `:4609`).
  Test-only seam;
  production never uses this pattern.

- Provenance: BACKLOG/testing-and-ci.md#remount-test-seam-stale-generation-race (from the deleted random/pr2300-ci-triage-20260902.md item 5);
  verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The return value is computed under the same lock that bumps the requested generation, or the seam returns the requested generation and tests wait for `handled >= requested`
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
First recorded: 2026-09-26 (0b1e807ecba, by 'remount-test-seam-stale-generation-race')

PR 15 (fix/antalya-26.6/cas-remove-remount-machine, c64cf779b15, not yet merged) deleted `scheduleRemountForTest` with the remount worker; nothing is left to fix.

2026-11-07 audit: reopened. scheduleRemountForTest is still in src on antalya-26.6 (ae6e7493aba) and antalya-26.8 (92d84fc434c); the removal branch fix/antalya-26.6/cas-remove-remount-machine is not on the Altinity remote.

2026-12-01: the TSan repetition run moved to CAS-598; this task now covers the seam change that returns the request it latched.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 1be6de14d5ae; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `3e1379f43e4a` (source commit `995e53bc6f9c` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/CasMountRuntime.cpp:1199-1204: scheduleRemountForTest still calls scheduleRemount, then re-takes driver_mutex and returns remount_requested_generation > remount_handled_generation; also still exposed at CasPool.h:886.. Changes: label quick-win. Pointers stale: CasMountRuntime.cpp:1080-1085 is now :1199-1204..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 4–7 h + CI.
Assessment: size XS -> S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Return call-specific admission from the existing scheduling critical section and exercise the shutdown and fast-worker cases on TSan.
Finding: The seam reads shared pending work after submission. All checked lines can misreport acceptance.
Remaining work: Share the locked enqueue operation, preserve the production stop/terminal predicates, generation bump, park transitions, notification and call-attempt accounting, and compute the test bool from this submission and the running-worker flag while holding that same lock. Use the bool option because callers already verify recovery separately; a handled-generation waiter would need its own stop/terminal outcome and notification guarantees.
Links: No prerequisite. CAS-294.3 later moves this seam behind the test adapter. CAS-403 concerns the same worker but fixes a separate stop-versus-install path. Suitable for one stabilization commit and applicable to both release lines.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-225
---
<!-- COMMENTS:END -->
