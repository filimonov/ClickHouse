---
id: CAS-222
title: "Verify the ASan memory tracking fix on CAS release lines"
status: To Do
assignee: []
created_date: '2026-09-16'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'area:upstream'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:issue'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-8
dependencies: []
references:
  - src/Common/MemoryWorker.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2349'
  - 'https://github.com/Altinity/ClickHouse/issues/2299'
  - 'https://github.com/Altinity/ClickHouse/pull/2300'
priority: medium
type: task
ordinal: 280000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Verify the sanitizer memory tracking fix and decide whether `cas-gc-rebuild` still needs it.

**Why.** An ASan CAS test run failed after memory tracking jumped to 15.4 GiB. The fix is present on the current `26.8` line.

**Goal.** Qualify an ASan CAS run and resolve the old branch requirement.

**Details.**
- On the ASan CAS stateless lane, `MemoryTracking` jumped from 1.8 MB to 15.4 GiB in one second and stayed there. PR #2300 run 8 had 22 failures across two shards, with `(total) memory limit exceeded`.
- The non-jemalloc `MemoryWorker` branch replaced a negative tracker with resident memory. ASan inflates that RSS. The problem is not CAS-specific.
- PR #2349 fixed `antalya-26.6` in `0c9c89743cc` and closed #2299. It uses `__sanitizer_get_current_allocated_bytes`.
- The 2026-09-26 audit reported that `cas-gc-rebuild` still used `MemoryTracker::updateAllocated(resident, ...)` at `src/Common/MemoryWorker.cpp:913-916`. It was 137 commits behind Antalya.
- Provenance: `BACKLOG/testing-and-ci.md#asan-memory-tracker-snap`, candidate (a); checked against `8b87aa15d21` and `8d62c314ec1`.
- The 2026-11-21 update reports the fix on 26.8 at `src/Common/MemoryWorker.cpp:583`. The checked `cas-pr1` code also uses `memory_usage.allocated` at `:1008-1019`. Decide whether `cas-gc-rebuild` needs the cherry-pick. Record an ASan CAS stateless run without the `MemoryTracking` jump or ordinary-test memory-limit failures.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 cas-gc-rebuild's `MemoryWorker` uses the sanitizer allocated-bytes value in the negative-tracker correction
- [ ] #2 One ASan CAS stateless run shows no one-second `MemoryTracking` jump and no memory-limit failures on ordinary tests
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
First recorded: 2026-09-16 (cbf3fe14e36, by 'asan-memory-tracker-snap')

PR #2384 (merged into antalya-26.6 as `2f4f092bb58`, CI only) caps RustFS's blocking pool on the CAS-S3 lanes; RustFS shares the server's cgroup, so its RSS counted as ClickHouse memory. Also not on cas-gc-rebuild yet.

2026-10-22, on `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8): the fork's 26.8 draft (PR Altinity/ClickHouse#2540) carried the `MemoryWorker` fix inside the CAS branch; the clean branch does not. It needs its own PR to antalya-26.8 (listed in the branch's PR body as a carry-over).

2026-10-22 correction: the note above is wrong for antalya-26.8. #2349 is already cherry-picked there (`61da1843e13` + `a10547bddcd`, 2026-10-08; `src/Common/MemoryWorker.cpp:583`, `:1008-1019`), so PR 2579's base and `feature/cas-disk-transactions` carry the fix without a separate PR. Only cas-gc-rebuild still lacks it (0 matches for `__sanitizer_get_current_allocated_bytes`; last touch `7f4da0e22ae`).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1 (26.8 line) src/Common/MemoryWorker.cpp:583 uses __sanitizer_get_current_allocated_bytes, so the fix is on the code the project now targets; task text still names cas-gc-rebuild, which the 2026-10-22 note says still lacks it. Changes: description: Update paragraph appended. Size: XS. Would settle it: whether cas-gc-rebuild is still a delivery target; an ASan CAS stateless run showing no MemoryTracking jump and no memory-limit failures (AC2); the CAS-432 ASan cas-s3 lane red is a separate matter.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: XS -> S (label updated). Estimate: 2–4 h + CI.
Assessment: size XS -> S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the allocator correction as shipped on both Antalya lines and retain a single full-run check for the historical accounting failure.
Finding: Sanitizer allocation correction shipped on both release lines. Retain one paired tracker and stateless qualification.
Remaining work: Replace the stale port criterion with the two verified delivery refs. Attach one full ASan CAS stateless run on the target with second-resolution `MemoryTracking` and `MemoryTrackingUncorrected` from `system.metric_log`, physical RSS and cgroup context, and both shard verdicts. Inspect large consecutive changes and correlate any unexpected total code 241 with test names. Count intentional per-query memory-limit fixtures separately.
Links: CAS-302 owns the branch-wide sync question. CAS-432 owns shard completion and peak RSS. CAS-321.2 owns diagnostic capture. No product dependency or stabilization code commit for the current lines.
Owner questions: 1. Does `cas-gc-rebuild` still produce a supported binary that needs #2349, or can qualification target the Antalya delivery lines only?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-222
---
<!-- COMMENTS:END -->
