---
id: CAS-566
title: Keep query cancellation from marking healthy parts broken
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
updated_date: '2026-12-22 12:13'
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

2026-12-19, remaining findings of the same search and runs.
Callers still without the cancellation check on upstream master (isQueryCancellation is called only from MergeTreeSequentialSource and the readers): the serialization.json CORRUPTED_DATA wrap, the projection handlers and the outer catch of checkDataPart; ReplicatedMergeTreePartCheckThread::checkPartImpl (tests isRetryableException only, chooses TryFetchMissing); IMergeTreeDataPart::loadColumnsChecksumsIndexes and loadProjections; MergeTreeData::loadDataPart; the restore classification.
Merged upstream neighbours that are NOT in antalya-26.8 and narrow the same class (backport candidates, none covers cancellation): https://github.com/ClickHouse/ClickHouse/pull/112874 (26.12; checkDataPart rethrows retryable errors instead of returning empty checksums); https://github.com/ClickHouse/ClickHouse/pull/127381 (26.11; EIO during part load is retried; adds isIOErrorException, which PR 112918 depends on); https://github.com/ClickHouse/ClickHouse/pull/119381 (26.10; CHECK TABLE aborted by shutdown fails instead of reporting broken; presence in the fork not checked). Already in the base: https://github.com/ClickHouse/ClickHouse/pull/112871 (Azure transient errors).
Other open upstream work, not this defect: 116257 (reader and prefetch cancellation), 128189 (stop flag polled inside part-check reads), 130811 (S3 backoff cancellation).
Porting: by hand, not as a cherry-pick. From 112918 only the call-site hunks (about 40 lines in 6 files), keeping isQueryCancellation where it is; it needs isIOErrorException from 127381. From 113423 the isCodeOfCancelledQuery part (query_status->throwIfKilled and a code comparison), self-contained.
What the detach path does on a CAS disk, from the runs of 2026-12-19 (the trigger there was a manifest defect, not a killed query; the path after "looks broken" is the same): the part AND the parts it covers are detached (broken_ and covered-by-broken_ prefixes); with two replicas the part is fetched back in about 7 s; with one replica it is replaced by an empty part, count() goes to 0, and system.replicas shows nothing wrong (is_readonly 0, queue_size 0). Nothing detaches a part without an explicit CHECK TABLE (idle, full reads, restart tried). Recovery on a CAS disk: stop the server, rename the detached part with clickhouse-disks move, start, ATTACH PART; documented in docs/en/antalya/cas/operations/troubleshooting.md section attach-prefixed-detached-part on branch fix/antalya-26.8/cas-tmp-projection-leftovers. Attaching both the covered part and its cover duplicates rows.
Not done: no run with a killed query as the trigger on this build; the listed damage actions other than replicated CHECK TABLE were not exercised.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->
