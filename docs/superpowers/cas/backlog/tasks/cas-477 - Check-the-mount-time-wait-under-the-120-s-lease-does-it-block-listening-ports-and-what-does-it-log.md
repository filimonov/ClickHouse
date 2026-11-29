---
id: CAS-477
title: "Check startup readiness while a CAS lease expires"
status: To Do
assignee: []
created_date: '2026-11-13 03:02'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:lease'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:2-3d'
dependencies: []
priority: medium
type: task
ordinal: 582000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure startup after a hard kill with the default and an explicitly long mount lease.

**Why.** The server can wait for the old lease before accepting connections.

**Goal.** Document readiness, supervisor timeout behavior and any need for progress logging.

**Details.**
- After a hard kill a server waits out the old lease before it mounts a CAS disk (about 138 s with the 120 s default, 43 s before).
  An earlier note said the wait logs once at Information; the CI run below logged it twice.
  Check on a stand whether the server listens during the wait, whether a supervisor start timeout can kill it, and whether progress logging is needed; update the upgrade notes.
  Source: whole-branch review of wave 1 of PR https://github.com/Altinity/ClickHouse/pull/2831, tmp/prbundle/wave1/final/umbrella-aggregate.md (V-07).

- Update 2026-11-21: The default mount lease is now 40 s (feb86da1f4a, ContentAddressedSettings.cpp:80), so the post-kill wait is shorter than the 138 s quoted; redo the numbers for the default and for an explicit 120 s lease.
  The archived 120 s run answers the native-port and duplicate-start questions below.
  Verify current readiness, supervisor behavior and progress logging.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-13: answered in part by CI run 43379266824 of PR 2831: the wait is on the main thread before the server listens (port 9000 closed, status file held), logged twice at Information ('waiting ~131000 ms (token-stability observation)'); a 60 s start timeout plus a second start attempt hits the status-file lock. See the hard-restart task created today and tmp/prbundle/wave1/ci2/hard-restart.md.

2026-11-17: The default mount lease is 40 s since PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit feb86da1f4a (30 s -> 120 s -> 40 s). Earlier notes that name 120 s no longer describe the default. At 40 s a restart after a kill waits about 47 s and the write window in a store outage is 14 s.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1 ContentAddressedSettings.cpp:80 mount_lease_ttl_ms default is 40000 (commit feb86da1f4a 'Default the CAS mount lease to 40 s'), not the 120 s the title and description assume. Changes: type unset -> task: a stand check; description: Update paragraph appended. Links: related CAS-482 (skip the full wait with a local lease witness). Pointers stale: 120 s default and 138 s wait in title and description. Would settle it: the stand check itself (does the server listen during the wait, supervisor start timeout, logging) was not found recorded.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged: Archived 120 s runs answer the native-port and retry questions; current-build readiness, supervisor coverage and upgrade guidance remain.
Size: unset -> M (label updated). Estimate: 1–1.5 d.
Assessment: size M, estimate 1–1.5 d (bucket 2-3d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Qualify startup at 40/10 and opt-in 120/10 on one current build, then document readiness and timeout behavior.
Finding: Archived 120 s runs prove native port refusal and duplicate start. The 40 s ready time is still unmeasured on HEAD.
Remaining work: Use the existing restart fixture shape against a current binary, with a configured disk, no unsafe bypass, and controlled GC so the predecessor slot survives for observation. Compare 40/10, 120/10 and a 120-to-40 restart. Record kill, wait lines, native/HTTP listening and first query, optional metrics/introspection if configured, readiness notification, exact reclaimed epoch and PID lifetime.
Links: Same investigation as CAS-405.3's final-binary kill timing. CAS-480 owns the reproduced 60 s regression; CAS-482 is the shelved local witness proposal. A docs-only stabilization commit can follow the measurement.
Owner questions: 1. Is one observation-start pair plus the reclaim line sufficient for explicitly long leases, or should the wait emit a rate-limited progress line? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-477
---
<!-- COMMENTS:END -->
