---
id: CAS-262
title: Reject dot segments in CAS namespaces
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-01 00:48'
labels:
  - 'user-impact:none'
  - 'area:formats'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasLayout.cpp
priority: low
type: bug
ordinal: 327000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A malformed namespace can contain `.` or `..` segments.

**Example.** `Layout::checkNamespace` accepts a namespace containing `..`.

**Goal.** Reject exact dot segments and correct the validation comments.

**Details.**
- The local storage backend also enforces its own base; the old escape claim below is not established. No normal production path is known to generate such a namespace. See `Formats/CasLayout.cpp:383-406`.
- Historical context (corrected above where needed): `Layout::checkNamespace` (`CA/Formats/CasLayout.cpp:322-342`) rejects an empty namespace, empty segments and the reserved
`_files`/`_manifests` segments, but not `.` or `..`. Every sibling validator (`validateServerRootId`, `isCanonicalRefName`,
`isCleanRelativeNamespaceFileName`, the manifest entry-path check) rejects them, and two comments claim parity.
On the emulated local backend keys are filesystem paths, so the earlier review raised a possible `..` escape from the pool root; the local backend also enforces its own base. No production path
builds such a namespace today (identifiers are escaped or hex UUIDs).

Provenance: BACKLOG/formats-and-storage.md#checknamespace-admits-dot-segments (2031-triage CAS-091); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `checkNamespace` throws on a `.` or `..` segment, with gtest cases next to the existing namespace-validation cases
- [ ] #2 The comments of `checkNamespace` and `validateNamespace` match the code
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
First recorded: 2026-08-21 (5b3f6c38a57, by 'checknamespace-admits-dot-segments')

2026-12-01, stabilization batch 2: implemented on the working branch (commit b5d580f684de) and REMOVED at the final review. Rejecting dot segments only in the validator is not enough and breaks existing data: a backup to Disk('cas', '.') creates a dot-segment catalog namespace through the namespace-file path, which opens a catalog life without calling checkNamespace (registerBackupEnginesFileAndDisk.cpp:65, BackupIO_Disk.cpp:85, CA/Parts/PartPathParser.cpp:369, ContentAddressedTransaction.cpp:1071); cas-fsck and GC rebuild would then throw BAD_ARGUMENTS when building a manifest prefix; existing dot-segment manifests would fail ordinary reads and the GC fold, and in decommission the throw can land outside the protection-view handler after the owner tombstone and drain have started (CasDecommission.cpp:561). The task needs validation at namespace creation and an explicit compatibility policy for lives that already exist. The implementation and its tests stay in the working branch history (the commit and its revert) for reuse. Evidence: tmp/stab/batch-02/final/FINAL-REVIEW-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasLayout.cpp has no "." or ".." comparison anywhere; checkNamespace (near :399) rejects only _files segments among reserved names. Changes: none. Pointers stale: CasLayout.cpp:322-342 moved to about :390-405.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 2–3.5 h + gates.
Assessment: size XS -> S, estimate 2–3.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Reject exact dot segments in namespace-bearing manifest paths and correct the comments that describe validation.
Finding: Manifest key builders still accept dot segments. Opaque ref keys bypass the check; local storage enforces its own base.
Remaining work: Add an exact segment check in `Layout::checkNamespace` with `BAD_ARGUMENTS` and a diagnostic identifying the namespace and segment. Keep existing reserved-name and empty-segment errors. Update the declarations and definition comments, the manifest test comment, and the stale opaque-ref examples in the layout and ledger comments.
Links: No prerequisite or duplicate identified. CAS-261 also concerns namespace admission but changes MergeTree DDL for a different ambiguity. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-262
---
<!-- COMMENTS:END -->
