---
id: CAS-641
title: Move parts between plain S3 and CAS disks with server-side copy
status: To Do
assignee: []
created_date: '2026-12-16 19:05'
updated_date: '2026-12-18 11:40'
labels:
  - 'area:write-path'
  - 'area:read-path'
  - 'area:backend'
  - 'complexity:large'
  - 'risk:high'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'needs:decision'
  - 'needs:spec'
  - 'user-impact:medium'
dependencies: []
references:
  - docs/superpowers/cas/reports/2026-12-16-plain-s3-cas-move/README.md
  - src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp
  - src/Disks/DiskObjectStorage/DiskObjectStorage.cpp
  - src/IO/S3/copyS3File.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2508'
priority: medium
type: feature
ordinal: 741000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Moving a part between a plain S3 disk and a CAS disk on the same endpoint downloads and re-uploads every byte through the server.

**Example.** A 180 MB part: `MOVE PARTITION` between two plain S3 disks sends 0.2 MB; the same move to or from CAS sends 180 MB each way.

**Goal.** S3 copies the payload in both directions. The server transfers small files and a bounded prefix of large ones.

**Subtasks**
- CAS-641.1: take blob digests from `checksums.txt` on a move onto CAS, behind a disk setting, `cityhash128` pools only.
- CAS-641.2: CAS to plain S3 by ranged server-side copy. Independent; smallest; start here.
- CAS-641.3: plain S3 to CAS by multipart assembly, with and without trusted checksums, any pool hash. Depends on CAS-641.1.

**Measured** (build 20a939d7b91f on `altinity/antalya-26.8`, RustFS 1.0.7, one table, one policy, a 171.7 MiB Wide part; traffic from the store container's network counters). Scripts, logs and the stand config: `docs/superpowers/cas/reports/2026-12-16-plain-s3-cas-move/`.

| Move | Into S3 | Out of S3 |
|---|---|---|
| plain to plain (control) | 0.19 MB | 0.14 MB |
| plain to CAS, `cas_staging_backend=local` | 180.6 MB | 180.4 MB |
| plain to CAS, blobs already in the pool | 0.25 MB | 180.3 MB |
| plain to CAS, `cas_staging_backend=s3`, repeated move | 361.5 MB | 360.9 MB |
| CAS to plain | 180.6 MB | 180.5 MB |

- Data and `hash_of_all_files` matched after every move. Moves are correct today, only expensive.
- Measure download with `ReadBufferFromS3Bytes` or the store's network counters. `WriteBufferFromS3Bytes` also counts server-side copies (150 MB for the plain to plain move).

**Why it happens** (names as of `altinity/antalya-26.8` 3f56661956c2)
- `DiskObjectStorage::copyFile` takes the server-side route only when neither disk is content-addressed.
- `DataPartStorageOnDiskBase::clonePart` to a CAS disk runs `copyDirectoryContentIntoTransaction`: a sequential `readFile` + `writeFile` per file. The blob `HEAD` runs after the file is read and hashed, so a blob already in the pool still costs a full read.

**Facts the subtasks rely on**
- A CAS blob object is a 256-byte envelope (`blob_header_len` in `_pool_meta`) followed by the payload. The envelope carries a fresh `incarnation_tag` per publication; GC deletes a body by exact token, so two publications must never produce the same object bytes.
- S3 multipart: every part but the last must be at least 5 MiB. `[256 B][UploadPartCopy]` fails with `EntityTooSmall`; `[envelope + first 5 MiB uploaded][UploadPartCopy of the rest]` works. Checked on RustFS 1.0.7 and MinIO, not on AWS.
- A ranged `UploadPartCopy` needs a source object above 5 MiB (`MIN_SOURCE_SIZE_FOR_RANGE_COPY` in `src/IO/S3/copyS3File.cpp`).
- `checksums.txt` `file_hash` equals the blob key on a `cityhash128` pool: both come from `HashingWriteBuffer`. Verified for 32 blob files.
- `S3::Client::supportsMultiPartCopy` is false for GCS. GCS keeps today's path in all three subtasks.

**Decisions** (owner, 2026-12-18)
- Trusting `checksums.txt` is allowed only behind a disk setting, off by default, and only for `cityhash128` pools.
- Moves onto CAS must also work without the setting and on `sha256` pools.

**Rejected**
- Envelope at the end of the blob: saves 5 MiB per large file, changes the frozen on-S3 format.
- Copying the plain object as a blob without an envelope: the `ETag` would repeat between incarnations.
- Reusing `cas_staging_backend=s3` as is: it needs a complete `[envelope][payload]` object already in the bucket.

**Related.** CAS-254 (correctness of moves off CAS; holds in this run), CAS-116 (measurement at scale), CAS-273, CAS-274 (other move shortcuts), CAS-300 (the same copy for `BACKUP`, PR 2508).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 CAS-641.1, CAS-641.2 and CAS-641.3 are done
- [ ] #2 docs/en/antalya/cas/operations/migration.md states what a move in each direction transfers through the server, per mode
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
