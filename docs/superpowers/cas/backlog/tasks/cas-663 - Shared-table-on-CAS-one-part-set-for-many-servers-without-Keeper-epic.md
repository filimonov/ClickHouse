---
id: CAS-663
title: 'Shared table on CAS: one part set for many servers, without Keeper (epic)'
status: To Do
assignee: []
created_date: '2026-12-23 14:02'
labels:
  - 'area:replication'
  - 'area:ref-ledger'
  - 'area:read-path'
  - 'complexity:epic'
dependencies: []
documentation:
  - docs/superpowers/specs/2026-12-23-cas-shared-table-design.md
priority: medium
type: design
ordinal: 766000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Several servers use one table with one part set on one CAS root. The ref log on S3 is the only authority for the part set, and one server at a time (the leader of the table) appends to it. No Keeper.

Draft design, not approved: `docs/superpowers/specs/2026-12-23-cas-shared-table-design.md`. It comes from reading code at `6402de001b92`. Nothing was run and nothing is modelled.

**Why.** With `ReplicatedMergeTree` on a CAS pool the blobs are shared, but:

- every replica runs every mutation, and by default every merge;
- replication through Keeper repeats what the shared storage already gives;
- a new server relinks every part before it is useful, so the cluster cannot grow and shrink cheaply.

**Direction.** All state of the table lives on S3: part set, block numbers, deduplication, mutations and schema as ref log records, the leader as a lease object, reader pins as one object per server. Polling replaces the Keeper watch, with an HTTP hint from the leader.

**Stages.** Each one is useful without the next and gets its own subtask when it starts.

1. Read-only servers, no new engine and no format change.
   - 1a: `ContentAddressedMetadataStorage::refresh` follows the log by a `GET` of the next key, and reads `_ckpt` about once a minute to detect that it fell behind a snapshot. A read-only `MergeTree` drops parts that vanished. A read-only pool refuses every write.
   - 1b: reader pins, so the writer keeps the parts that a query on a reader still uses.
2. A new engine (working name `CASMergeTree`): a table without a home server, a table lease and a change of the leader. Changes the pool format.
3. `INSERT` on any server: it uploads the blobs and the manifest, the leader commits.
4. Merges and mutations on any server, assigned by the leader.

**Limits of stage 1.** A reader sees only the parts on the CAS disk. With hot data on local disks it sees only the cold parts, so stage 1 is fully useful only for tables that are completely on CAS.

**Main risks.**

- Two leaders append to one log, and GC deletes the blobs of a commit on its way to the leader. Both need a TLA+ model before the code of stages 2 and 3.
- Hooks in `MergeTreeData`, which is shared upstream code.

**Rejected.** `SimpleReplicatedMergeTree` (https://github.com/ClickHouse/ClickHouse/pull/136245) over CAS: it needs Keeper, and every replica that has the source parts still merges. Appends from every server with `If-None-Match`: every commit can conflict, and the core of `CasRefLedger` is rewritten at once.

**Related.** CAS-114 (part discovery fails on a read-only disk that shares the pool), CAS-617 (attach without one `GET` per part), CAS-661 (log tails in the mount lease, which would replace the polling per table), CAS-540 (one catalog per server root), CAS-493 (`walkRefChain` for read-only walks), CAS-295 (separate read-only open of a pool).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The owner approved the design, or the epic is closed with the reason
- [ ] #2 Stage 1a: a server without a lease runs SELECT on a table that another server writes, and INSERT, merge, DROP PARTITION and TRUNCATE of the writer become visible on it
- [ ] #3 Stage 1a: a test proves that a read-only pool sends no write request
- [ ] #4 Stage 1b: a query on a reader survives a merge and the part cleanup on the writer
- [ ] #5 Measured on S3: time from ATTACH to the first query for 1,000 and 100,000 parts, delay from INSERT to visibility, requests per idle table; the owner decided on stage 2 with these numbers
- [ ] #6 Stages 2 to 4 are separate subtasks with their own designs, or are dropped with the reason
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
