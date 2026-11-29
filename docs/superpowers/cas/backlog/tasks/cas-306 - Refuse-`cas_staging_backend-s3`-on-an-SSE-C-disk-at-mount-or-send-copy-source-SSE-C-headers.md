---
id: CAS-306
title: 'Reject or support SSE-C with S3 staging'
status: To Do
assignee: []
created_date: '2026-09-26 12:54'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'area:write-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:2031-triage'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-6
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp
  - src/IO/S3/copyS3File.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2031'
documentation:
  - docs/en/antalya/cas/bucket-requirements.md
  - docs/en/antalya/cas/architecture/backend.md
priority: low
type: bug
ordinal: 385000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** S3 staging may fail to publish blobs on a disk using customer-provided encryption keys.

**Example.** A native copy without source SSE-C headers is expected to fail.

**Goal.** Reject this configuration at mount or make the copy work.

**Details.**
- With `cas_staging_backend = s3`, a staged blob is published by a native same-store copy (`ObjectStorageCopyMode::NativeOnly`, `CA/Backend/CasObjectStorageBackend.cpp:930`).
An object written with an SSE-C key can only be the source of a copy when the request carries the `x-amz-copy-source-server-side-encryption-customer-*` headers. No such header is sent anywhere in `src/` on either branch.
The writable-mount gate checks only `supportsCopyMode(NativeOnly)` (`CA/ContentAddressedMetadataStorage.cpp:859-869`), and `S3ObjectStorage::supportsCopyMode` looks only at `allow_native_copy` (`src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp:777-782`).
So a disk with `server_side_encryption_customer_key_base64` and S3 staging mounts, and then a staged publish is expected to fail at copy time; this has not been reproduced against an SSE-C bucket. The failure is fail-closed with no corruption.
The 2026-08-21 ledger assumed a mount probe that falls back to local staging; the mount now explicitly never substitutes local staging, so that premise is gone.
Cheapest fix (CAS-only): refuse the mount when S3 staging is combined with an SSE-C key, and name the combination in `bucket-requirements.md`. The alternative, copy-source headers in `copyS3File`, is generic S3 code and needs the upstream-consult step.

- Provenance: docs/superpowers/cas/2031-triage.md#cas-090 (2031-triage CAS-090; the ledger's 'fail-closed probe falls back to local staging' is superseded by the NativeOnly mount gate). Verified 2026-09-26 against cae9288ee65 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6). Not reproduced against an SSE-C bucket, hence needs:repro.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A writable mount with `cas_staging_backend = s3` and an SSE-C key either refuses with a message naming both settings, or publishes staged blobs successfully
- [ ] #2 A test against an S3 service that enforces SSE-C (MinIO or RustFS with KMS/SSE-C enabled) covers the chosen behaviour
- [ ] #3 `docs/en/antalya/cas/bucket-requirements.md` states how SSE-C interacts with S3 staging
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1: no copy-source SSE-C header anywhere in src, no SSE-C guard or doc mention under ContentAddressed/ or docs/en/antalya/cas (grep -i 'sse.c|customer_key' hits are unrelated 'lookup key' lines). Changes: impact:operability. Pointers stale: CasObjectStorageBackend.cpp:930, ContentAddressedMetadataStorage.cpp:859-869 and S3ObjectStorage.cpp:777-782 not re-checked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 7–10 h + fixture if needed.
Assessment: size S, estimate 7–10 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Reject writable S3 staging with effective SSE-C settings before opening the pool and document the supported configuration.
Finding: Native copy omits source SSE-C headers. The first copy may fail or reach the fresh-envelope retry. Guard mount and reload.
Remaining work: In the existing writable-staging gate, use a non-secret SSE-C predicate on the effective S3 storage/client and return a configuration exception naming `cas_staging_backend` and `server_side_encryption_customer_key_base64`. Keep the shared copy contract intact. Check the effective merged auth candidate before installing any reload that would introduce the same invalid combination, so the previous client stays active.
Links: No prerequisite or known duplicate. Stabilization candidate as a narrow guard with focused coverage. Generic copy-source SSE-C support would be a separate shared S3 change.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-306
---
<!-- COMMENTS:END -->
