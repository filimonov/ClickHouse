---
id: CAS-634
title: Keep data when the object store loses or delays an acknowledged blob
status: To Do
assignee: []
created_date: '2026-12-15 13:55'
labels:
  - 'area:write-path'
  - 'area:replication'
  - 'area:read-path'
  - 'complexity:large'
  - 'risk:high'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'needs:decision'
  - 'user-impact:critical'
  - 'origin:issue'
  - 'touches:settings'
dependencies: []
priority: high
type: enhancement
ordinal: 735000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A CAS pool has one copy of every blob for all replicas, so a blob the store loses is lost for every replica at once. In SUP-31831 (server `26.8.39.20001.altinityantalya`, MinIO AIStor) the store answered success to the `PUT` of two blobs of part `202601_8_8_0`; ten minutes later both keys were absent. `ReplicatedMergeTree` detached the part as broken, fetched it again from the other replica by manifest relink (same absent bodies, twice "successful"), and then replaced it with an empty part: 250710 rows lost. GC deleted nothing and no `PUT` error was ignored. The root cause on the store side is not established. Source: `tmp/SUP-31831/incident-report.md` in the master worktree.

Goal: a store that loses or delays an acknowledged object must not turn into a silent, automatically confirmed loss.

Candidate changes, from the incident report (ids as in the report):
- R4. Fetch after `broken`: remember the blob hashes that broke the part and check them before `promote`. A relink that returns the same absent bodies must not count as a successful fetch. Needs a policy for a shared pool before the part is replaced with an empty one. Independent of the store-side cause.
- `NO_SUCH_KEY` on a blob read is not retried (`src/IO/S3Common.cpp`), and the part goes to broken at once. A temporary absence becomes permanent through the chain broken, relink, empty part. Decide what a reader does on the first `NoSuchKey` of a blob that a committed manifest references.
- R3. Check before commit: after all blobs of a build are uploaded and before `promoteBuild`, check again the new blobs whose `HEAD` was reissued or whose publication was ambiguous; when one is absent, run `ensureBlobPresent` again while the source is still on the node; refuse the commit without a confirmation. A setting, off by default.
- R2. One `HEAD` after `PUT` only for a key whose `HEAD` before the upload was reissued. A different ETag is not a loss (parallel publication).
- R1. `s3_check_objects_after_upload` on a CAS disk: available today, not verified on a stand; does not cover manifests and ref logs. Verify and document, or reject.
- D3. Delayed check of new blobs after commit (`HEAD` after tens of seconds), off by default, modes "only blobs whose `HEAD` was reissued" and "all". Open question: writer-side queue (lost on restart) or GC (does not know which blobs had a reissued `HEAD`; a reference appears at precommit, before the body).
- D5. Add CAS context (disk, pool, manifests, absent hashes) to the existing lost-part signal (`Part ... is lost forever`, `ReplicatedDataLoss`).
- D6. Regular `cas-fsck` on test stands.
- R5. A longer first-attempt timeout for a blob `HEAD` (500 ms plus an immediate reissue puts two requests on one new key). Only after the store-side mechanism is confirmed.

Out of scope here: the `cas_log` row for a read of an absent blob and the `HEAD` and attempt counts in `cas_log` rows (D1, D2, D4 of the report) go into the introspection core PR. Not proposed: changing the `HEAD` before `PUT` protocol, uploading the body on every insert, detecting external deletion as a supported scenario.

Order suggested by the report: R4 and the empty-part policy first; R3 as a switchable mode compared with R1 and R2 on a stand; D3 and R5 after the store audit log.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A fetch after a part was detached as broken does not report success while the blobs that broke it are still absent
- [ ] #2 The behaviour of a reader on NoSuchKey for a blob referenced by a committed manifest is decided and tested
- [ ] #3 A decision on the pre-commit check (R3) against R1 and R2, with measured request cost
- [ ] #4 A decision on the delayed post-commit check (D3) and where it runs
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
