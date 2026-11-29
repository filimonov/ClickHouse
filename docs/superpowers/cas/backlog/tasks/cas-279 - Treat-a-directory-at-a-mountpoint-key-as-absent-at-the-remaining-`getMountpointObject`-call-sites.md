---
id: CAS-279
title: 'Handle directories at local mountpoint keys'
status: To Do
assignee: []
created_date: '2026-07-23'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - utils/ca-soak/scenarios/BACKLOG.md
priority: low
type: bug
ordinal: 346000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some local CAS operations try to read a directory as a file.

**Example.** The read can return `CANNOT_READ_FROM_FILE_DESCRIPTOR` with `Is a directory`.

**Goal.** Handle directories consistently at every mountpoint read.

**Details.**
- On the local backend `getMountpointObject` opens a pool subdirectory as a file and throws `CANNOT_READ_FROM_FILE_DESCRIPTOR`
("Is a directory"). `99b244a9444` fixed `existsFile` and `getStorageObjects` via `Store::mountpointObjectExists`
(`CA/ContentAddressedMetadataStorage.cpp:1509`, `:1970`). Still unguarded: `CA/ContentAddressedTransaction.cpp:880`, `:1524`,
`:1527`, `:1693` and `CA/ContentAddressedMetadataStorage.cpp:1749`. S3 has no directories, but RustFS on a filesystem may.

- Provenance: BACKLOG/formats-and-storage.md [STATELESS-04286 EISDIR]; scenario entry STATELESS-04286-getmountpoint-eisdir. Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each remaining call site either treats a directory as absent or fails closed with a named error; the choice is recorded per site
- [ ] #2 `04286_content_addressed_remote_data_paths` and a RustFS run of the same probe pass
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
First recorded: 2026-07-23 (1989155d7e4, by 'STATELESS-04286 EISDIR')

Merged from u19b-soak (merge into CAS-279): Soak ledger entry STATELESS-04286-getmountpoint-eisdir is already carried by CAS-279; no new facts.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedTransaction.cpp:1057,1749,1752,1926 and ContentAddressedMetadataStorage.cpp:1832 still call getMountpointObject unguarded; only existsFile/getStorageObjects use mountpointObjectExists (:1573, :2052). Changes: none. Links: retired by CAS-276 if Mode::Posix lands. Pointers stale: call sites moved: ContentAddressedTransaction.cpp now :1057 :1749 :1752 :1926, MetadataStorage.cpp :1832 (task :880 :1524 :1527 :1693 :1749).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–10 h.
Assessment: size S -> M, estimate 7–10 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: stabilization PR: Make mountpoint-file probes directory-safe and give local writes onto directories a deterministic refusal.
Finding: Five body-read sites remain. Local HEAD says absent on a directory, but create retries its conflict; 04286 is local only.
Remaining work: Record a decision for each site (AC1). Size (:1832) should use mountpoint HEAD size and return `FILE_DOESNT_EXIST` for a directory. Reuse that same metadata in the loose-file branch of `getStorageObjects`. Move source (:1749) should read via an explicit mountpoint-file operation with directory-as-absent semantics on local; a destination regular file can still satisfy the established single-writer replay rule.
Links: No hard prerequisite. CAS-276 may retire the local adapter, while the RustFS acceptance criterion is independent. CAS-277 / CAS-499 touch the same emulated write boundary and should preserve the same directory refusal.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-279
---
<!-- COMMENTS:END -->
