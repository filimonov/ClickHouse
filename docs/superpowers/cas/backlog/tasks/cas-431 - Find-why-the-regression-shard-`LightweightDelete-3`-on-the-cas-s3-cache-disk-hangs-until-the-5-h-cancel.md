---
id: CAS-431
title: >-
  Find why the `LightweightDelete (3)` regression job times out
status: To Do
assignee: []
created_date: '2026-11-04 23:11'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'area:testing'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - 'risk:low'
  - 'confidence:plausible'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:1w'
dependencies: []
priority: high
type: bug
ordinal: 534000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Find why a CAS lightweight-delete regression job exceeds its time limit.

**Why.** The job loses its logs on cancellation, so its failure cannot be diagnosed.

**Goal.** Identify the slow or stuck scenario and preserve evidence before the deadline.

**Details.**
- `RegressionTestsRelease / CASS3CacheLightweightDelete (3, --skip "/lightweight delete/disk ...")` is CANCELLED after about 5 h on every recent antalya-26.8 pull request: https://github.com/Altinity/ClickHouse/pull/2647 (2026-10-27), https://github.com/Altinity/ClickHouse/pull/2704 (run 41807147619, job 126498220379, 09:31-14:36 UTC on 2026-11-04) and https://github.com/Altinity/ClickHouse/pull/2508 (2026-11-04, where `CASLightweightDelete (3)` was cancelled as well). The job dies inside the suite step, so the set-commit-status and upload-logs steps never run: no `nice-new-fails.log.txt`, no node logs, no GitHub job log. The sibling shards pass: `CASLightweightDelete (3)` 1 h 23 min, `CASS3CacheLightweightDelete (1|2|4)` 36-86 min.

- Unknown: whether a scenario hangs (a stuck DELETE / mutation against the CAS disk) or the suite's wall time merely exceeds the cancel on the cas-s3-cache disk. Either way nothing is captured today.

- Approach: run shard 3 locally against the cas-s3-cache disk config with the TestFlows `--log` and a per-scenario timeout; if it hangs, dump `system.processes`, `system.mutations`, `system.cas_log` and stack traces of the stuck node at the moment of the hang. Also add a watchdog step to the regression job (upload logs on cancel) so the next hang leaves evidence.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The hanging scenario (or the slow set) is named with the server-side state at the hang: stuck query, mutation or CAS request
- [ ] #2 The regression job uploads logs on cancellation, so a hang leaves node logs and the TestFlows log behind
- [ ] #3 Shard 3 finishes on cas-s3-cache in the same order of time as its siblings, or its skip list is adjusted with the reason recorded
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
2026-11-05: on https://github.com/Altinity/ClickHouse/pull/2730 (run 41932962724) both `CASLightweightDelete (3)` and `CASS3CacheLightweightDelete (3)` were cancelled, so the non-cache lane hangs as well; https://github.com/Altinity/ClickHouse/pull/2773 (run 41932902021) ran without the CAS regression lanes.

2026-11-08: PR 2812 @bb9bf738a0c: regression job 'CASLightweightDelete (3)' cancelled after 5h05m (18:25-23:30 UTC, run 42251790183).

2026-11-11: PR 2805 head `2f89c5db182`, CI run 42999688750 (triage: tmp/pr2805/run_42999688750/triage.md). Release `cas_s3_cache_lightweight_delete_3` was cancelled after 5 h 05 min inside the suite step (10:09 to 15:14 UTC). GitHub returns 404 for the job log, so the hang site is not known from this run.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task notes through 2026-11-11 show shard 3 still cancelled after about 5 h on PRs 2812 and 2805; no 'cancelled()' or 'always()' step found in .github/workflows/regression.yml of the worktree. Changes: label area:tests -> area:testing. Links: CAS-444's notes name CAS-340 for the same two lanes (not read).. Would settle it: a CI run after 2026-11-11 on antalya-26.8 showing whether shard 3 still hangs, and where the regression workflow's log-upload step lives.
---

author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21 (addendum): added risk:low, confidence:plausible.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 2–4 d diagnosis.
Assessment: size M, estimate 2–4 d (bucket 1w), complexity medium, risk low, certainty high.
Recommendation: do now: Capture per-scenario progress and server state before the job timeout, then use that evidence to diagnose both CAS lanes.
Finding: Both lanes can time out. TestFlows already logs, but the shared reusable job skips upload on cancellation.
Remaining work: Pin the server binary and regression SHA, record the selected scenario paths, and compare progress by scenario/engine on cache and plain CAS. Give the suite an earlier internal deadline with time left for bounded diagnostics and upload before the 300-minute hard stop. Collect periodically or on a no-progress threshold while nodes are alive.
Links: No blocking task. CAS-340 shares the two lanes, but its measured slow DELETE is a completed assertion failure and has no demonstrated causal link to this cancellation. CAS-444 records that separate red.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-431
---
<!-- COMMENTS:END -->
