---
id: CAS-85
title: "Collect CAS garbage collection logs from CI runs"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'confidence:solid'
  - 'origin:soak'
  - 'theme:parity'
  - 'theme:ci-stabilization'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - ci/jobs/scripts/clickhouse_proc.py
  - 'https://github.com/Altinity/ClickHouse/issues/2298'
priority: medium
type: chore
ordinal: 120000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Preserve garbage collection logs from CAS stateless CI runs, including runs that time out.

**Why.** Missing history makes failed and timed-out runs harder to diagnose.

**Goal.** Make the required logs available without affecting non-CAS lanes.

**Details.**
- Run #2298 exposed a GC backlog runaway on the MSan and TSan CAS lanes. The investigation used a local rig because CI had no GC history.
- In the 2026-09-26 checked versions, `dump_system_tables` exported `query_log`, `trace_log`, `metric_log`, `part_log` and other tables, but not `cas_gc_log`. The old `TABLES` list was at `ci/jobs/scripts/clickhouse_proc.py:1260-1272`. The dump already opened CAS disks read-only.
- The original request was to add `cas_gc_log` on CAS lanes and consider `cas_log` within the row limit. Provenance: `BACKLOG/gc.md#janitor-page-hardcoded` ask 5; verified against `59494ebf366` and `0dbbd797792`.
- On 2026-11-21, the task recorded that `cas_gc_log` and `cas_log` dumps had landed in `9fddee6d03b`, merged via `0aa837e942e`. The current optional table list is at `ci/jobs/scripts/clickhouse_proc.py:1374`.
- A green run or a shard killed by the job time limit still uploads no dump, according to the update. CAS-321.2 also covers the time-limit gap.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A CAS stateless lane run's artifacts contain `cas_gc_log` with round and phase rows
- [ ] #2 Non-CAS lanes and the master binary's config are unaffected (unknown table skipped, not a failure)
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

Identifier trace: the earliest docs mention of `query_log` is 2026-06-05 (2c762c70d33); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 (branch head a3967637843, draft, not merged). Commit 9fddee6d03b "Dump `cas_gc_log` and `cas_log` from CI lanes that mount a CAS disk" covers: #2 `dump_system_tables` adds the two tables only when a server config holds `<metadata_type>cas</metadata_type>`, and skips a table that `EXISTS TABLE` reports absent, so non-CAS lanes keep their list. Still open: #1 only for a run that completes and fails (the dump runs then; a green run dumps no system table). `cas_gc_log` and `cas_log` were dumped in job 131765755569 of run https://github.com/Altinity/ClickHouse/actions/runs/43379266824, and no job failed on the scrape step. Evidence on the head tree: `CAS*` gtests 3052 passed (release) and 3056 (ASan), 59 of 59 `*_cas_*` stateless tests.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Delivered in PR 2831 by `9fddee6d03b`. Open: a shard killed by the job time limit uploads no dump.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: 9fddee6d03b is an ancestor of the checked branch; ci/jobs/scripts/clickhouse_proc.py:1374 OPTIONAL_TABLES = [cas_gc_log, cas_log]; task notes 2026-11-17 name the remaining gap. Changes: size trivial -> small (S): remaining gap is the dump on time-limit kill; one script, one CI check; description: Update paragraph appended. Size: S. Pointers stale: TABLES list is no longer at clickhouse_proc.py:1260-1272; optional CAS tables at :1374.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> duplicate (high), CHANGED: CAS-321.2 owns the same timeout export and can carry the green-run criterion.
Size: S -> M (label updated). Estimate: 2–3 days.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: merge into CAS-321.2: Retain successful-run GC history and non-CAS compatibility as explicit criteria alongside timeout collection. (merge target: CAS-321.2; no status or dependency changed, the merge is for the owner)
Finding: Failed 26.8 shards export GC rows. Green and hard-timeout gaps belong with CAS-321.2; the 20M threshold does not cap export.
Remaining work: Under CAS-321.2, wire an explicit CAS full-shard soft deadline that reserves time for the longest configured in-flight test, bounded flush/collection and result upload. Full-shard expiry must report incomplete coverage: `ci/jobs/scripts/functional_tests_results.py:330–362` treats the existing graceful code as benign for partial checks.
Links: Same timeout fix as CAS-321.2; diagnostic input to CAS-223 and CAS-450 and evidence for CAS-321. No product prerequisite. A CAS-only bounded green artifact is a stabilization commit candidate; the timeout and verdict work needs its own CI change.
Owner questions: 1. Require recovery within a controlled shard time budget, or also require partial artifacts after hard cancellation? 2. On green runs, retain a bounded recent history on every CAS lane, or only selected qualification lanes?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-85
---
<!-- COMMENTS:END -->
