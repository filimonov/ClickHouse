---
id: CAS-254
title: Copy file contents when moving parts off a CAS disk
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:1d'
milestone: m-0
dependencies: []
references:
  - src/Disks/DiskType.cpp
  - src/Disks/DiskObjectStorage/DiskObjectStorage.cpp
  - src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2415'
priority: medium
type: bug
ordinal: 319000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Moving parts from CAS to a plain object-storage disk may copy the wrong bytes or fail.

**Example.** A same-endpoint `MOVE PARTITION` can encounter an empty inline object key.

**Goal.** Move actual file contents and verify the result on both move paths.

**Details.**
- The following is the original code-reading finding; current copy handling needs end-to-end verification.

- `DataSourceDescription::operator==` ignores `metadata_type` (`src/Disks/DiskType.cpp:35-38`), so a CAS s3 disk and a plain
s3 disk on the same endpoint compare equal and `DiskObjectStorage::copyFile` (`src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:291-322`)
takes the raw server-side copy. `clonePart` branches only on the destination (`src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp:790`),
so `MOVE PART`/`PARTITION` or a TTL move from CAS to such a disk copies `[envelope][payload]` for blobs and an empty key for
inline files. Every real part has inline files, so today the move fails loudly, leaving garbage objects.
Moving data back off CAS is part of the first-deployment gate (roadmap §1, CAS-116).
Open PR #2415 fixes the same `copyFileImpl` path for `BACKUP` (inline bytes via `readInlineDataToString`, blob payload offset
via `getObjectPayloadOffset`); it probably covers this path too, but no test proves it.
Alternatives: refuse the move on a CA source, or make the equality see `metadata_type` (generic code, needs the upstream-consult step).

- Provenance: BACKLOG/formats-and-storage.md#move-out-copies-envelope-bytes ([mixed-ca-tiered-topology]); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6). Code-reading finding, so capped at Medium by the priority rule; raise it if the CAS-116 migration run hits it.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An integration test moves a partition from a CAS disk to a plain s3 disk on the same endpoint and back, and the row checksums match
- [ ] #2 The same test covers a TTL move out of CAS
- [ ] #3 If PR #2415 is the fix, the test lands with it or right after it and fails without it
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
First recorded: 2026-08-04 (f08734d17df, by 'mixed-ca-tiered-topology')

PR #2415 (draft) changes exactly this path: `DiskObjectStorage::copyFileImpl` reads inline entries via `readInlineDataToString` and passes the blob payload offset from `IMetadataStorage::getObjectPayloadOffset`. Its test covers BACKUP only; AC #1-#2 (MOVE and TTL move) still need their own test.

2031-triage CAS-020: the MOVE/TTL-move half of the audit's same-endpoint server-side copy finding (`getStorageObjects` returns the envelope key without the payload offset; inline files return an empty key). BACKUP half is CAS-300; the audit ranks it #2 in 'Where to start'.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (`5dea0a6b57cc`). The tests move data from CAS to plain S3 and back, and by TTL. They failed on a server with the native copy fix removed, which proves criterion 3. Set Done after merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: DiskObjectStorage.cpp:863 copy path now reads inline data via readInlineDataToString (the PR 2415 fix is present on the checked branch); tests/integration/test_cas_backup_s3_native_copy/test.py:402,575,587,623,704 run MOVE PARTITION ... TO DISK across disks. Changes: none. Pointers stale: DiskType.cpp:35-38 equality still ignores metadata_type (unchanged), fix went into the copy path instead. Would settle it: whether those MOVE tests go CAS -> plain s3 on the same endpoint and back with checksums (AC1), and whether any test covers a TTL move out of CAS (AC2).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the copy fix shipped on both lines, but the required same-endpoint return and TTL coverage remain open.
Size: M -> S (label updated). Estimate: 5–8 h + CI.
Assessment: size M -> S, estimate 5–8 h (bucket 1d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Track the missing same-endpoint move matrix and its regression qualification as a test-only stabilization change.
Finding: Both lines stream CAS file bytes on exit. Same-endpoint return and TTL-to-S3 tests remain open.
Remaining work: Extend `test_move_partition_from_cas_to_s3_disk_with_empty_arrays` with exact active `system.parts.disk_name` checks before and after each leg and a return move to `disk_cas_backup_s3`. Check ordered data or all-column fingerprints and `CHECK TABLE` on each destination. Add a same-policy TTL case in that suite.
Links: CAS-300 delivered the common copy fix and backup tests. This test matrix is a cheap precursor to the production-scale CAS-116 move, which still owns performance and GC measurements. Suitable as one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-254
---
<!-- COMMENTS:END -->
