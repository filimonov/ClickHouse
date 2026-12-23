---
id: CAS-5
title: Verify fresh blob publication after a deletion intent
status: Done
assignee: []
created_date: '2026-08-30'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:observability'
  - 'area:testing'
  - 'area:write-path'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Primitives/CasEvent.h
  - utils/ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py
  - src/Disks/tests/gtest_cas_upload_detached.cpp
priority: medium
type: enhancement
ordinal: 11000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Give S16 a deterministic case that sees a deletion intent and confirms a fresh blob publication.

**Why.** The existing reuse event records intent before the upload. It alone does not prove that publication succeeded.

**Goal.** Check an acknowledged `blob_put` with `publication_reason=intent_present` for the selected blob. Decide whether the audit also needs the fresh provider etag.

**Details.**
- `CA/Pool/CasPartWriteTxn.cpp:441-446` emits `BlobReuseResurrect` with the observed old etag. The acknowledged publication event records `publication_reason` at `:559-565`.
- The S16 source in this workspace sums adopt and resurrect events at `utils/ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py:382-389`. This file is absent from the checked `cas-pr1` tree, so its deployed version was not verified.
- The following is historical context; the original claim that the enum has no emitter no longer holds:
- `CasEventType::BlobReuseResurrect` is declared (`CA/Primitives/CasEvent.h:19`, `CasEvent.cpp:21`) but has had no emitter
since blob publication became unconditional after a mandatory HEAD (`907c3b5ce7d`). The `Condemned` publication branch
(`CA/Pool/CasPartWriteTxn.cpp:462`) raises no event or counter at all.
The invariant "revival is a fresh re-upload, never a GET of the condemned object" has unit coverage
(`CASUploadDetached.CondemnedLocalResurrection` and `CondemnedS3Resurrection` in `src/Disks/tests/gtest_cas_upload_detached.cpp`
assert a new etag), but the S16 soak card (`utils/ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py:373-388`) lost its
only direct end-to-end check and now relies on a negative proxy that would miss a revival returning correct bytes.
Giving the existing enum member an emitter on the `Condemned` branch fixes the dead vocabulary and the coverage gap together.
Adding an event is not a protocol step: the HEAD-before-PUT sequence is unchanged (decision-1).
- Provenance: BACKLOG/operability-and-introspection.md#blob-reuse-resurrect-no-emitter (S16 soak triage 2026-08-30); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
- Update 2026-11-21: The dead-vocabulary half is done: `BlobReuseResurrect` is emitted at `CA/Pool/CasPartWriteTxn.cpp:418` on the intent-present branch (the `Condemned` branch at :462 no longer exists in that form). Remaining scope: decide whether the row should carry the fresh etag, and give S16 a deterministic condemned-reuse phase that asserts `blob_reuse_resurrect` > 0 (today it asserts adopt + resurrect combined).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A test links the observed deletion intent to an acknowledged fresh `cas_log` `blob_put`; decide whether to include the new etag
- [x] #2 S16 deterministically observes intent and asserts acknowledged fresh publication in its condemned-reuse phase
- [x] #3 No `CasEventType` member remains without an emitter or an explicit removal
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
First recorded: 2026-08-30 (c9add971c3f, by 'blob-reuse-resurrect-no-emitter')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: Emitter exists: cas-pr1 Pool/CasPartWriteTxn.cpp:418 emits BlobReuseResurrect (outcome intent_present, counter CASBlobReuseIntentPresent), added in 61af4b01913. S16 (utils/ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py:381-391) asserts adopt + resurrect > 0 together and its comment says zero reuse events is legitimate on a fast drain.. Changes: impact:operability; description: Update paragraph appended. Pointers stale: CasPartWriteTxn.cpp:462 Condemned branch; CasEvent.h:19 / CasEvent.cpp:21 line numbers; s15_s18 lines 373-388. Would settle it: AC#1 asks for the NEW etag in the row; the row carries the observed (condemned) etag in `token`, not the republished one. AC#2 (S16 asserts the resurrect count alone is nonzero) is open and conflicts….
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S -> M (label updated). Estimate: 6–9 h.
Assessment: size S -> M, estimate 6–9 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Require S16 to prove that an observed intent led to an acknowledged fresh publication, and decide separately whether the audit needs the provider-issued token.
Finding: The resurrection row records intent before PUT. S16 needs a pinned intent cut and an acknowledged publication check.
Remaining work: Preserve the observed token and describe `blob_reuse_resurrect` as an intent observation. Use the acknowledged `blob_put` with `publication_reason=intent_present` as the positive S16 oracle. Add a targeted phase in an isolated pool with periodic GC stopped on all members. Run manual rounds singly (STOP permits RUN, `src/Interpreters/InterpreterSystemQuery.cpp:1146–1155`) until the fixture's exact body and corresponding intent both exist.
Links: No hard dependency. Coordinate harness work with CAS-507 and audit consumers with CAS-290. Supports the intent qualification in CAS-505.
Owner questions: 1. Is the required audit identity the observed old token plus an acknowledged publish row (recommended), or must the row carry the provider-issued fresh ETag? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-5
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. S16 condemns blobs, inserts them again and links each observed deletion intent to its acknowledged publication: 4 of 4 in the run 20261223T035548. Decision: the row gets no new etag field.
<!-- SECTION:FINAL_SUMMARY:END -->
