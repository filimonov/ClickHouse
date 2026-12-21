---
id: CAS-287
title: Measure whether a short ref-ledger batching window helps inserts
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'theme:parity'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
milestone: m-2
dependencies:
  - CAS-176
  - CAS-83
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f25
  - >-
    docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#conclusions
priority: low
type: spike
ordinal: 359000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure whether a short ref-ledger batching window helps inserts.

**Why.** The canary spent 748 ms of an 887 ms insert waiting in the queue.

**Goal.** Measure whether a short batching window reduces wait and requests.

**Details.**
- The ref lane is the canary's insert bottleneck: lane ~100% busy, 748 ms of an 887 ms insert is queue wait, 3.1 mutations per flush in steady state and up to 34 in removal bursts, at most ~5 flushes per second (audit section 1, F25).
- The lane is a leader/follower group commit with no delay: the leader carves every pending item at once (`CA/Pool/CasRefLedger.cpp:2059` `appendRefOpsOnRuntime`, `:2753` `flushRefBatch`).
- Each flush costs one `_log` PUT and one `_ckpt` PUT.
- A delay-and-combine window of a few milliseconds may raise mutations per flush and cut PUTs, at the cost of latency when the lane is idle.
- Measure after CAS-176 (flush from four round trips to two) and CAS-83 (no repoint), which change the flush cost this depends on.
- Provenance: umbrella-roadmap.md section 2 bullet 'Ref-lane batching'; filed 2026-09-26 (user decision).
- Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A soak or stand run records mutations per flush, flushes per second and insert lane wait with no window and with at least two window sizes
- [ ] #2 The result states whether a window lowers p50 and p99 insert latency and PUTs per part, and the recommendation is recorded in the task
- [ ] #3 If the window helps, a follow-up task with the chosen size is filed; if not, the task closes with the numbers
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

Identifier trace: the earliest docs mention of `flushRefBatch` is 2026-07-12 (e1e76106f40); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-14: part of the direction in CAS-487 (cheaper ref-log append instead of fewer appends). Measured on 26.8: of about 6 ms added per INSERT only 1.9 ms is store time, the rest is ref batch queue wait (8.5 -> 15.5 ms).

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit 18be198c7ab: an append is one `_log` create; `_ckpt` is written only at creation and by snapshot publication. The premise "an append is 4 requests" no longer holds. Re-measure the combine window against a one-PUT append.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No window exists: `git grep -i 'combine_window\ | batch_window'` in the CAS tree and docs finds nothing. Premise moved: task note 2026-11-17 says an append is now one `_log` create (PR 2831); CAS-487 owns the direction. Left: Re-measure against a one-PUT append, with at least two window sizes. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no combine window in Pool/CasRefLedger.cpp (flushRefBatch still carves all pending at once); task notes 2026-11-14/17 record the 26.8 numbers (queue wait 8.5 -> 15.5 ms) and that an append is now one _log PUT (18be198c7ab, PR 2831). Changes: none. Links: dependencies CAS-176 and CAS-83 are partly delivered; related CAS-487. Pointers stale: CasRefLedger.cpp:2059,:2753 line cites; 'two round trips' premise now one PUT per append. Would settle it: the window-vs-no-window measurement (AC1) against the one-PUT append; the task's premise of a four-request flush is stale.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2.5–4.25 d.
Assessment: size M, estimate 2.5–4.25 d (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: schedule: Run a controlled zero-window versus short-window experiment on the current one-create append path before proposing a production setting.
Finding: Carve is a compatible prefix and the queue timer includes service. The one-create lane still lacks a matched window experiment.
Remaining work: Prototype a bounded, default-zero wait for a warm live ready lane with a lone ordinary item. Use the runtime CV with a monotonic fixed deadline and release the shared queue mutex while waiting. Wake when useful compatible work arrives or when admission closes. Recheck runtime, fence, removal, wedge and lease budget at exit, keep enough admission budget to send, and bypass the experiment for whole-shard, terminal, recovery and already queued work.
Links: The measured paths from CAS-176 and CAS-83 are delivered on this HEAD, so their residual qualification need not block the spike. Share measurement with CAS-487 and coordinate the removal-load profile with CAS-286.
Owner questions: 1. When PUTs per part improve but p99 regresses on the idle or lightly loaded control, should the result be rejected (recommended) or evaluated against a specified latency budget?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-287
---
<!-- COMMENTS:END -->
