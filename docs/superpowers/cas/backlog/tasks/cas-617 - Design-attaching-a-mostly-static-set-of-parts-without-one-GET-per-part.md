---
id: CAS-617
title: Design attaching a mostly static set of parts without one GET per part
status: To Do
assignee: []
created_date: '2026-12-07 19:50'
updated_date: '2026-12-23 11:35'
labels:
  - 'area:read-path'
  - 'area:formats'
  - 'touches:on-s3-format'
  - 'complexity:large'
  - 'risk:high'
  - 'confidence:speculative'
  - 'needs:spec'
  - 'needs:measurement'
  - 'origin:customer-question'
  - 'user-impact:medium'
milestone: m-9
dependencies:
  - CAS-16
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
priority: medium
type: design
ordinal: 722000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Server start reads one manifest per part. A table with 1,000,000 parts on a CAS disk costs about 1,000,000 GETs before it is ready.

**Example.** A beta prospect keeps old data on the CAS disk, where parts are almost never merged or mutated, and asked how long a restart takes with 1 million parts. Expected sequence per table, by the CAS author (not measured):
- a few LISTs;
- one read of the part list from the ref log;
- one GET per part (its manifest);
- one more GET per part when the primary index is too large to sit inline in the manifest and is loaded at start.
The GETs run in parallel, but 1 million requests is still minutes of start time and a visible request bill.

**Goal.** Open a large, nearly static part set with a few GETs instead of one per part, without making every change of one part a rewrite of a million-part object.

**Idea, not a decision.** A point-in-time read-only snapshot of a part set in one object (or a few), similar to an Iceberg manifest list. The same object could serve point-in-time read-only backups and snapshots. Open questions:
- Parts lose their mutual independence: any merge, mutation, drop or attach of one covered part invalidates or patches the snapshot. Worth it only when the covered set is almost static; say how a covered part leaves the snapshot (overlay of changes, rebuild threshold, or snapshot covers only parts older than N).
- The CAS side looks tractable (the snapshot is one more content-addressed object named by the ref log and kept alive by GC). The hard part is the MergeTree side: how part loading accepts a batch of part metadata instead of opening each part.
- Interaction with inline placement and the 16 MiB manifest cap (`CAS-16`, `CAS-257`), and with format freeze since 26.6.4 (new object kind must be forward compatible).

**Related limits from the same conversation, not part of this task.** Recommended keeping sharding for now, with all shards in one bucket and one pool per shard:
- one GC leader per pool; hundreds of writers can outpace it;
- S3 request rate per prefix (3,500 writes/s by default) scales automatically but cannot split one hot prefix.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Measure server start on a CAS table with 100,000 and 1,000,000 parts at current HEAD: GETs, LISTs, wall time, with and without a loaded primary index; compare with the per-table sequence in the description.
- [ ] #2 Spec: snapshot object format, who writes it and when, how a changed or removed covered part is handled, how GC keeps snapshot and parts alive, forward compatibility with the frozen format.
- [ ] #3 Spec names the MergeTree loading entry point that would accept a batch of parts, and says whether that is possible without changing upstream part loading; if not, the minimal upstream change.
- [ ] #4 State the start-time and request targets for 1,000,000 mostly static parts.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
