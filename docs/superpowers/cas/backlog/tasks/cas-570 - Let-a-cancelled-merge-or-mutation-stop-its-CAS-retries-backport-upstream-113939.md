---
id: CAS-570
title: >-
  Let a cancelled merge or mutation stop its CAS retries: backport upstream
  #113939
status: Done
assignee: []
created_date: '2026-11-27 00:36'
updated_date: '2026-11-29 21:58'
labels:
  - 'area:upstream'
  - 'area:write-path'
  - 'touches:upstream-code'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:medium'
  - 'risk:medium'
  - 'needs:decision'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/SPEC-STOP.md
  - 'https://github.com/ClickHouse/ClickHouse/pull/113939'
priority: low
type: upstream
ordinal: 675000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
No owner stop reaches a merge or a mutation: they run on background threads with no query, so `CurrentThread::checkIfNotCancelled`, which `Backend/CasOwner.cpp` consults, never reports their cancellation (`SYSTEM STOP MERGES`, a cancelled mutation, table shutdown). PR 2970 states this in `docs/en/antalya/cas/operations/troubleshooting.md#stopping-cas-work` ("no stop interrupts ... merges"). Their CAS requests retry to their own bounds.

Upstream https://github.com/ClickHouse/ClickHouse/pull/113939 (merge `356ae390b44`, prerequisite `9e118a6716f`, mutation fix `d6c03f0c5369`) installs a paired boolean and throwing task predicate before the inner prepare, which `checkIfNotCancelled` sees. A gap stays after it: a merge is registered in `MergeList` only after its sizes are computed under the list mutex (`src/Storages/MergeTree/MergeList.cpp`), so early work is not cancellable.

Consequence: a cancelled merge on a failing store keeps retrying CAS requests until their counts or windows end.

Before backporting, check two things: a merge that then gets `ABORTED` (236) from CAS must not be re-queued at once, which is the loop CAS-256 records (`ReplicatedMergeMutateTaskBase::executeStep` treats `ABORTED` as "not an error"); and whether export-part tasks, which install only `query_is_canceled_predicate`, keep working with the fork's S3 read-cancel patch (CAS-232.2).

Deferred in the stop design, table `#deferred` of `tmp/intents/gaps/SPEC-STOP.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A merge and a mutation cancelled while their CAS request is being retried stop at the next failed attempt (gtest or integration test with a failing store)
- [ ] #2 A merge that stops this way is not recomputed in a loop (CAS-256 repro)
- [ ] #3 The registration gap in `MergeList` is closed or recorded with its window
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-27 measurement on the PR 2970 build (tmp/soak-2970/phase1/REPORT.md, Q4; out/S4_stopmerges/): SYSTEM STOP MERGES issued while a merge was uploading its 740 MB result to a CAS disk through a 2 MB/s link did not stop it; the part committed 345 s later. The commit stage (blob uploads) has no cancel point for a merge. Same gap as this task: the merge's cancellation does not reach CAS work.

2026-11-27 size estimate (tmp/intents/gaps/STUDY-UPLOAD-STOP.md): the backport is upstream 9e118a6716f (setter of the predicates, about 37 product lines without the vector-index part) plus PR 113939 (about 80 lines), all in shared code; the fork's ThreadGroup::setCancelPredicate (export tasks) has to be reconciled with upstream's setQueryCancellationPredicates. By itself it does not stop a merge that is already uploading: the body copy checks nothing. That needs the in-body check described in the study (option A1).

Done in https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29): upstream 9e118a6716f, 8802b185fc2, 356ae390b44 (PR 113939) ported with the blocker commits 66ab027fa0e, c3d80332e98, 85c0301d2b5, 16d34d5a333 and the shutdown commits 691db87c896, d59f7af75b3, 589d92cfa62. Design: docs/superpowers/specs/2026-11-28-cas-merge-upload-stop-design.md.
<!-- SECTION:NOTES:END -->
