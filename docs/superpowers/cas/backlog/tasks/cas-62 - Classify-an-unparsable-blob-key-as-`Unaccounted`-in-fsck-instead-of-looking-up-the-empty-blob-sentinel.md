---
id: CAS-62
title: >-
  Classify an unparsable blob key as `Unaccounted` in fsck instead of looking up
  the empty-blob sentinel
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-24 20:18'
labels:
  - 'area:fsck'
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
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
priority: low
type: bug
ordinal: 76000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`CA/Tools/CasFsck.cpp:954` classifies an unreachable listed object with `layout.parseBlobKey(bkey).value_or(BlobRef{})`.
`BlobRef{}` is `{CityHash128, all-zero digest}`, which is exactly the identity of an empty blob (`IHashingBuffer` starts at `state(0, 0)`),
and zero-length blobs are creatable. The `in_run_hashes.contains(hash)` branch (`:973`) needs no token match, so a foreign key can be labelled
`AwaitingGc`/`StaleEdge` instead of `Unaccounted` whenever the pool holds an empty cityhash128 blob in the GC snapshot.
One report label, not data: `report.unreachable` is counted before classification. The comment at `:951-953` asserts the false safety claim.
Fix: keep the `std::optional<BlobRef>` and route a parse failure straight to `Unaccounted`; correct the comment.

Provenance: BACKLOG/operability-and-introspection.md#fsck-unparsable-blob-key-sentinel-collides-with-the-empty-blob (2031-triage CAS-124); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with an empty blob in the GC snapshot and a foreign key under `blobs/` shows the foreign key classified `Unaccounted`
- [ ] #2 The comment near the parse states the real rule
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
First recorded: 2026-08-21 (78f9dea6122, by 'fsck-unparsable-blob-key-sentinel-collides-with-the-empty-blob')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Tools/CasFsck.cpp:1471 still layout.parseBlobKey(bkey).value_or(BlobRef{}). Changes: none. Pointers stale: CasFsck.cpp:954 is now :1471.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–3 h.
Assessment: size XS -> S, estimate 1.5–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Give malformed listed bodies an explicit advisory classification before attempting to join them to GC rows.
Finding: A listed, unreferenced empty body lets a malformed key borrow its GC label. The existing foreign-blob test uses a parseable key.
Remaining work: Immediately after incrementing `unreachable`, keep the optional and handle null as `Unaccounted`, emitting the original listed key and size with a malformed-key detail reason. Only parsed refs proceed to shard coverage, token checks, and run membership. Update the false comment and describe foreign keys in the enum and CLI summary wording, which now implies all unaccounted objects may be transient (`programs/disks/CommandFsck.cpp:174–178`).
Links: No prerequisite. CAS-33 tracks reclaiming genuine bodies with no edge. CAS-308 tracks zero-byte object publication and verification. Both are separate from key attribution. Candidate for one stabilization commit and independent release ports.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-62
---

author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit f72f06b4d94 'Classify an unparsable blob key as Unaccounted in cas-fsck'). An unparsable key under `blobs/` is `Unaccounted` before any lookup; five gtests in `gtest_cas_fsck.cpp` cover the empty-blob, no-state and unread-snapshot cases; the shared key parser returns no value only for invalid syntax.
---
<!-- COMMENTS:END -->
