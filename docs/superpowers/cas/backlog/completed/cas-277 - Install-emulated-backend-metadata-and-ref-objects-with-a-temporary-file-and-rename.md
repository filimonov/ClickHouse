---
id: CAS-277
title: 'Install local metadata and references atomically'
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp
priority: low
type: bug
ordinal: 344000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A reader can observe a partially written local CAS object.

**Example.** Concurrent fetches can write the same `detached/<part>` reference.

**Goal.** Install complete metadata and references atomically.

**Details.**
- Blob bodies on the emulated backend are installed atomically (`emuPublishBlobAtomically`, `CA/Backend/CasObjectStorageBackend.cpp:488`),
but ordinary metadata and ref writes go through `emuWrite` (`:478`, called `:867`) and `LocalObjectStorage::writeObject` on the
final key with `O_TRUNC`. A concurrent reader of the same key can see a half-written object; the known case is two concurrent
fetches writing one `detached/<part>` ref. Safe on S3 (atomic PUT). CI, unit tests and local pools only.

- Provenance: BACKLOG/formats-and-storage.md [B66a]; the POSIX backend would retire it. Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Mutable emulated writes go through a sibling temporary file plus rename, keeping the existing lock and token semantics
- [ ] #2 A gtest with a concurrent reader never observes a partial object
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
2026-11-30: closed as a duplicate of CAS-499; all details moved there.

First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `LocalObjectStorage` is 2026-06-11 (99466809c92); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 CasObjectStorageBackend.cpp:495-503 emuWrite still writes the final key via writeObject(Rewrite), no temp file and rename; only blobs use emuPublishBlobAtomically (:505). Changes: impact:wrong-result. Links: retired by CAS-276 if Mode::Posix lands. Pointers stale: emuWrite now at :495 (task :478), call site :881 (task :867), emuPublishBlobAtomically :505 (task :488).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> duplicate (high), CHANGED: CAS-499 owns the same write path, with the ref-catalog incident and listing requirements.
Size: S -> M (label updated). Estimate: 1.5–2.5 d shared.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: merge into CAS-499: Carry over the concurrent-reader acceptance criterion and implement one atomic installation path for ordinary emulated writes. (merge target: CAS-499; no status or dependency changed, the merge is for the owner)
Finding: Same truncation path as CAS-499. A parked raw reader catches it; the same-adapter full read waits for the writer.
Remaining work: Implement in CAS-499. Stage ordinary writes in an exclusively created sibling, keep the current read-only and path checks, and finalize before rename. Preserve the precondition, rename and token mint under the existing lock. Remove failed scratch files and surface the original error.
Links: Same fix as CAS-499. No hard prerequisite. CAS-276 and its planning task CAS-276.1 may eventually retire the adapter. CAS-278 covers expiry, CAS-279 mountpoint reads, and CAS-276.2 the deployment contract.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-277
---
<!-- COMMENTS:END -->
