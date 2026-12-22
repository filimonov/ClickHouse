---
id: CAS-618
title: Read ahead the ref log when a CAS table is first opened
status: To Do
assignee: []
created_date: '2026-12-08 08:47'
updated_date: '2026-12-22 19:48'
labels:
  - 'area:ref-ledger'
  - 'area:read-path'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'user-impact:high'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefProtocol.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasKeyReader.h
priority: high
type: enhancement
ordinal: 723000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The first open of a CAS table (cold `ATTACH`, server start) rebuilds its ref table from the latest snapshot plus every ref-log record after it, one sequential GET per record. Recovery reads through `CapturingKeyReader` (`Pool/CasRefLedger.cpp:206`, used at `:1286`), whose `window()` is 0 and `hint()` is a no-op, so the read-ahead that `walkRefChain` (`Pool/CasRefProtocol.cpp:906`) already has never fires on this path.

**Measured.** Release `26.8.39.20001.altinityantalya`, AWS S3 eu-central-1 from a workstation (~50 ms per GET), table of 200 single-insert parts:
- `cas` cold `ATTACH` 6.08 s: 4.68 s single-threaded walk of 94 ref-log records (`CASRootGet` 94), ending on the expected `NoSuchKey` for `ns/stream/<life>/_log/0000000000000001-0000000000000259.zst`; 0.95 s loading 200 manifests on 64 threads; ~0.45 s LIST, root reads, statistics.
- `cas` hot `ATTACH` (ref table in memory) 0.40 s.
- `s3` cold `ATTACH` 2.17 s, hot 1.95 s (1801 GETs each).

With the walk parallel, cold `ATTACH` on CAS drops to about 1.5 s, below `s3`.

**Worst case.** A snapshot is published once more than `snapshot_log_count_threshold` = 256 records or 1 MiB accumulate (`Pool/CasPool.h:301`). So a table can need up to ~256 sequential GETs before it loads parts: ~13 s at 50 ms, ~3-5 s inside an AWS region. Every table pays this at server start.

**Smart read-ahead: fewer 404s.** Plain fixed-depth hinting past the end of the log turns each hint into a wasted GET that answers 404. Sources of "how far the log goes", cheapest first:
1. Up to the checkpoint frontier (`committed_through`, the walk's `old_frontier`): every key is known to exist, so hint the whole window with zero 404s. `walkRefChain` already does this when given a reader with a window.
2. Past the frontier: one `LIST` of `_log/` starting after the last known key returns the keys that exist, up to 1000 per page. Hint exactly those. The LIST is only a hint source; the walk still reads exact keys and still proves its end with an exact-key read, so a short or stale LIST costs a slower walk, never a wrong table. Recovery lists a cold prefix (the previous session ended), where the LIST is trusted anyway.
3. Without a LIST: ramp the depth (1, 2, 4, ... up to the window) while hints hit, and drop to 1 after a miss. At most one window of 404s at the end instead of one per hint.

The single terminal 404 that proves the end of the chain stays.

**Scope.** Recovery path only (`ensureRefTableRecovered` and its walk). The writer append path and GC intake are out of scope. No format change.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Recovery reads ref-log records in parallel: a cold ATTACH of a table with 200 records after its snapshot issues them with up to the reader window in flight, not one at a time
- [ ] #2 Records up to the checkpoint frontier are read without any 404
- [ ] #3 Past the frontier, wasted 404 reads are bounded (by a LIST-guided hint or a ramp), and the count is visible in a ProfileEvents counter
- [ ] #4 The walk still proves its end with an exact-key read; a LIST that misses keys only slows the walk (gtest with a store that omits LIST entries)
- [ ] #5 Re-measured on real S3: cold ATTACH of the 200-part table vs s3, numbers recorded in the task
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
2026-12-22: the replay at server start can begin before the table is loaded. `DatabaseOrdinary::convertMergeTreeToReplicatedIfNeeded` probes the `convert_to_replicated` flag file while it reads the metadata. On a CAS disk, `ContentAddressedMetadataStorage::existsFile` of a table-level file goes through `CasRefLedger::namespaceFilesLifeIfReadable`, which runs `ensureRefTableRecovered`: two catalog reads and the full ref-log walk.
- Only `MergeTree` family tables that are not replicated are probed, and only on the first disk of the storage policy. A `ReplicatedMergeTree` table, or a policy with a local disk first, does not pay it.
- The recovered table stays in memory, so the table load should reuse it. Without the probe the walk would only move to the load. Read from the code, not measured.
- Measure server start with many such tables, not only a cold `ATTACH` of one table.
<!-- SECTION:NOTES:END -->
