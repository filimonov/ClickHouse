---
id: CAS-566
title: 'Upstream: MergeTree treats a killed query''s exception as part damage'
status: To Do
assignee: []
created_date: '2026-11-27 00:36'
labels:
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
After any failed request the S3 client throws the killed query's exception, and `QueryStatus` can rethrow an arbitrary stored cause. `isQueryCancellation` in `src/Storages/MergeTree/checkDataPart.cpp` recognizes only 394, 735 and 159, so shared code reads other causes as damage:
- replicated `CHECK TABLE`: the checker chooses `TryFetchMissing`, repair can remove the Keeper entry and queue a fetch;
- `CHECK TABLE`: a healthy projection marked broken, "check failed" rows; `serialization.json` read errors rewritten to `CORRUPTED_DATA`;
- foreground `ATTACH TABLE` and `RESTORE`: parts marked `broken-on-start` or `broken-from-backup`, a projection marked broken;
- replication-log attach of a detached part: renamed with the `broken` prefix;
- ordinary reads: a stored `BAD_ARGUMENTS` reported as a broken part.

Consequence: a kill or timeout during these commands can detach healthy parts, drop Keeper entries or trigger fetches. On any S3 disk, not only CAS.

Exists before PR 2970; the PR leaves it out because it needs shared code.

Fix direction: before converting an exception, accepting empty checksums or taking a damage action, ask the current owner (`CurrentThread::checkIfNotCancelled` inside a `try`), not the error code. Upstream first.

Specified in section `#sep-classifiers` of `tmp/intents/gaps/SPEC-STOP.md`; listed in `/home/mfilimonov/workspace/ClickHouse/cas-pr1/tmp/final-review5/CONTEXT.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 On a plain S3 disk, `CHECK TABLE` (plain and replicated), `ATTACH TABLE`, `RESTORE` and a projection check, each with one read failing and then the query killed, leave the part, the Keeper entry and the replication queue unchanged (tests without CAS)
- [ ] #2 Control: genuine corruption is still found, and a live query's transport failure keeps its handling
<!-- AC:END -->
