---
id: CAS-649
title: >-
  A GC rebuild on an older server fails instead of leaking removals when a
  manifest names a hash algorithm it does not know
status: To Do
assignee: []
created_date: '2026-12-18 22:16'
updated_date: '2026-12-21 21:00'
labels:
  - 'area:gc'
  - 'impact:storage-leak'
  - 'complexity:small'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Primitives/CasEnumWireTable.h
priority: low
type: bug
ordinal: 752000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
During `SYSTEM CAS GC REBUILD`, a part manifest written by a newer build with a hash algorithm word the running build does not know is treated as corrupted. For a part removed after the cursor of its table the rebuild then moves that table to the end of its ref chain with a warning, and the removals after the cursor are never reclaimed. This is a storage leak, not data loss. It needs a rolling upgrade with a rebuild run on the server that is still on the older build; the same rebuild after the upgrade succeeds.

Read from code at the head of pull request 3144, `5c6e4e228e69`:
- `decodePartManifest` reaches `blobHashAlgoFromWord`, which throws `CORRUPTED_DATA` for an unknown word (`Primitives/CasEnumWireTable.h:64-70`).
- The catch in the rebuild (`Gc/CasGc.cpp` near 7498-7503) rethrows only `UNKNOWN_FORMAT_VERSION` and codes that do not mean malformed bytes, so this case takes the chain-end path for `Role::RemovedAfterCursor`.
- The sibling case (`CORRUPTED_DATA` from `refreshAdmittedAlgos`) is already outside the decode `try` and fails the rebuild.

Wanted: an unknown algorithm word fails the rebuild with a message that names the newer format, as an unknown format version does. The decoder is shared with the read path, so the change needs one test per caller. No test covers the unknown-word branch of the rebuild today.

Owner decision 2026-12-18: a narrow case, does not block pull request 3144.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A rebuild that meets a manifest with an unknown hash algorithm word fails with an error that names the unsupported format, and leaves the previous GC state in place
- [ ] #2 A read of such a manifest reports the same error class as before or a more exact one, with a test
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
2026-12-21: criterion 1 is designed in section A1 step 3 of docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md; see CAS-637. Not scheduled.
<!-- SECTION:NOTES:END -->
