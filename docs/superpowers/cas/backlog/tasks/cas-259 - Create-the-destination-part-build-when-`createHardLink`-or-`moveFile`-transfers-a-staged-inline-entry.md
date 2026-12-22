---
id: CAS-259
title: Create a destination build for staged inline file transfers
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'complexity:small'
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
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - src/Disks/tests/gtest_ca_wiring.cpp
priority: low
type: bug
ordinal: 324000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A staged inline file transfer can fail when its destination is a new part.

**Example.** A cross-part `createHardLink` or `moveFile` can raise `LOGICAL_ERROR`.

**Goal.** Create the destination build before transferring an inline entry.

**Details.**
- `f7539af045c` made the inline write callback call `buildFor`, but the two transfer paths still do not: the staged-source Inline arm of `createHardLink` pushes the entry with no `buildFor` (`CA/ContentAddressedTransaction.cpp:1219-1231`), and `moveFile` calls `buildFor` only for `Blob` (`:1563-1575`).
- A cross-part transfer of an inline entry then reaches `publishStaging`'s "staged entries ... without a Build" `LOGICAL_ERROR` (`:445`), an abort under `abort_on_logical_error`, unless the destination ref is already committed.
- Not reachable from MergeTree today: `createHardLink` callers carry forward from committed parts and `moveFile` renames inside one part.
- Provenance: BACKLOG/formats-and-storage.md#staged-inline-hardlink-no-dst-buildtxn (2031-triage CAS-128); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 gtests next to `CASWiringWrite.InlineOnlyPartPublishesWithoutBuildCrash` (`src/Disks/tests/gtest_ca_wiring.cpp:936`) publish a cross-part inline hardlink and move
- [ ] #2 Both staged-inline arms, in `createHardLink` and `moveFile`, call the idempotent `buildFor(*dst, dst_st)` when the destination is a different part with no committed manifest to repoint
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
First recorded: 2026-08-21 (a41aaca7e24, by 'staged-inline-hardlink-no-dst-buildtxn')

2026-12-01, stabilization batch 3: implemented on the working branch (commit 4c0ebda503df) and REMOVED at the final review. Creating the destination build eagerly for a staged inline transfer into a new part has two wrong outcomes the parent code did not have. (1) Critical: a transfer stages a top-level inline file into absent part B; before it commits, another transaction publishes B with only nested files; the new build enables the scratch-replacement branch, which drops B before the ownership-conflict check; if the replacement then fails, rollback drops only the refs the failing transaction created and cannot restore B (the parent commit refused the conflict without touching B). (2) Hard-link an inline entry into absent B and unlink it in the same transaction (or move B's only entry back out): the entry is erased but the build survives, both empty-staging exits are bypassed and commit publishes an empty B; a caught allocation failure after build creation leaves the same empty build. The task needs transfer-only builds that are created at commit, or dropped when their last entry leaves, with tests for the conflict, the emptied destination and undo. The two tests of the commit are kept in the branch history (the commit and its revert). Evidence: tmp/stab/batch-03/final/FINAL-REVIEW-sol.md.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedTransaction.cpp:1385-1411 createHardLink staged-source Inline arm still pushes the entry via putEntry with no buildFor (only the Blob arm calls it at :1403). Changes: none. Pointers stale: CA/ContentAddressedTransaction.cpp:1219-1231,:1563-1575,:445 now ~:1385-1411,~:1692+ (moveFile), publishStaging elsewhere; moveFile arm not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + gates.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Give each fresh inline destination its own build and cover copy and move independently.
Finding: Both staged inline transfers miss the destination build on all three refs. Committed destinations can repoint.
Remaining work: Call `buildFor` in the accepted staged inline link arm and in the cross-part inline move arm. For move, establish it before marking or erasing the source so a build admission failure leaves the entry intact. Preserve pending blob handling, the unsupported-placement guard, source-wins replacement, exact-base checks and exception propagation.
Links: No prerequisite, unblocker or duplicate identified. The preceding direct-write fix `f7539af045c` and the cross-part blob fixture provide the precedent. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-259
---
<!-- COMMENTS:END -->
