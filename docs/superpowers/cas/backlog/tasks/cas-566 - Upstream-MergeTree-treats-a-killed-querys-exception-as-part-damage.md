---
id: CAS-566
title: Keep query cancellation from marking healthy parts broken
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
updated_date: '2026-12-19 15:29'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:medium'
  - 'risk:medium'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
  - /home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md
priority: medium
type: upstream
ordinal: 671000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A killed query can be mistaken for damaged part data.

**Example.** A failed S3 read followed by a kill may trigger a fetch or mark a healthy projection broken.

**Goal.** Check cancellation before reporting damage or taking repair action.

**Details.**
- The current `isQueryCancellation` still recognizes only three error codes at `src/Storages/MergeTree/checkDataPart.cpp:165-176`. Verify each listed damage action with a targeted test.

- Historical report: After any failed request the S3 client throws the killed query's exception, and `QueryStatus` can rethrow an arbitrary stored cause. `isQueryCancellation` in `src/Storages/MergeTree/checkDataPart.cpp` recognizes only 394, 735 and 159, so shared code reads other causes as damage: - replicated `CHECK TABLE`: the checker chooses `TryFetchMissing`, repair can remove the Keeper entry and queue a fetch; - `CHECK TABLE`: a healthy projection marked broken, "check failed" rows; `serialization.json` read errors rewritten to `CORRUPTED_DATA`; - foreground `ATTACH TABLE` and `RESTORE`: parts marked `broken-on-start` or `broken-from-backup`, a projection marked broken; - replication-log attach of a detached part: renamed with the `broken` prefix; - ordinary reads: a stored `BAD_ARGUMENTS` reported as a broken part.

- Historical report: Consequence: a kill or timeout during these commands can detach healthy parts, drop Keeper entries or trigger fetches.
  On any S3 disk, not only CAS.

- Historical report: Exists before PR 2970; the PR leaves it out because it needs shared code.

- Historical report: Fix direction: before converting an exception, accepting empty checksums or taking a damage action, ask the current owner (`CurrentThread::checkIfNotCancelled` inside a `try`), not the error code.
  Upstream first.

- Historical report: Specified in section `#sep-classifiers` of `tmp/intents/gaps/SPEC-STOP.md`; listed in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 On a plain S3 disk, `CHECK TABLE` (plain and replicated), `ATTACH TABLE`, `RESTORE` and a projection check, each with one read failing and then the query killed, leave the part, the Keeper entry and the replication queue unchanged (tests without CAS)
- [ ] #2 Control: genuine corruption is still found, and a live query's transport failure keeps its handling
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-19 upstream state (report docs/superpowers/cas/reports/2026-12-19-cas-529-566/UPSTREAM-REPORT.md): partly fixed. https://github.com/ClickHouse/ClickHouse/pull/128083 (merged 2026-11-05, readers only) is in antalya-26.8 as f1e6889510f6. The damage decisions (checkDataPart, ReplicatedMergeTreePartCheckThread::checkPartImpl, loadProjections, loadDataPart) are not covered by anything merged: open issue https://github.com/ClickHouse/ClickHouse/issues/134143; open https://github.com/ClickHouse/ClickHouse/pull/113423 makes isQueryCancellation accept the stored cause (about 30 self-contained lines in checkDataPart.cpp); open https://github.com/ClickHouse/ClickHouse/pull/112918 applies the check at the callers (large, changes requested, depends on isIOErrorException, absent in the fork). Consequence measured on a CAS disk on 2026-12-19 for the same detach path (docs/superpowers/cas/reports/2026-12-19-tmp-proj-leak/REPLICATED-REPORT.md): with a single replica, a part that CHECK TABLE judges broken is detached and replaced by an empty part; count() goes to 0 and the rows stay only in detached.
<!-- SECTION:NOTES:END -->
