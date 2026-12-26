---
id: CAS-142
title: Record refused GC rebuilds and prevent attempt reuse
status: Done
assignee: []
created_date: '2026-07-13'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:observability'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.h
priority: low
type: bug
ordinal: 184000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot reliably audit a refused GC rebuild. A late refusal can leave unadopted objects.

**Example.** A lost `gc/state` compare-and-swap returns a refusal after the fold seal has been written.

**Goal.** Report each result and ensure attempts cannot reuse artifact names.

**Details.**
- Current review: Gc/CasGc.cpp:5916-5959 writes the seal before a possible refusal; the event is emitted only after success.
- Correction: The old header claim is gone. Lease sequence alone cannot prevent reuse if lease give-back resets it; establish a durable reservation.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - `runGcRebuildNow`'s contract says "a refused rebuild writes nothing" (`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.h:206-208`).
  - The last refusal, a lost `gc/state` CAS (`Gc/CasGc.cpp:4576-4582`), comes after the flushed runs and the fold seal are already written (`:4565`), so it leaves a complete durable residue.
  - The residue is never adopted and later pruning removes it.
  - Attempt numbering comes from the per-shard flush count (`:4561-4563`), not from `lease.seq`.
  - A performed rebuild emits a `GcRebuild` `cas_log` event (`:4588`) but no `cas_gc_log` row, and a refusal records nothing.
  - Provenance: BACKLOG/gc.md#rebuild-refusal-leaves-run-and-seal-residue (2031-triage CAS-094) and [gc-rebuild follow-ups] part (a), no gc-round-log row for `rebuildBaseline`.
  - Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
  - Update 2026-11-21: The header comment no longer claims a refused rebuild writes nothing (ContentAddressedMetadataStorage.h:220-222).
  - Remaining scope to confirm: an audit record for refused rebuilds (AC #2) and attempt numbering from the lease rather than the per-shard flush count (AC #3).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The header comment matches the code: which refusals write nothing and which leave pruned residue
- [ ] #2 Every rebuild, performed or refused, leaves one audit record with its refusal reason, and a gtest checks the lost-CAS refusal writes it
- [ ] #3 Rebuild attempt numbers cannot collide across two refused rebuilds of one generation, proven by a gtest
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
- First recorded: 2026-07-13 (45a6c8ee2b6, by 'gc-rebuild follow-ups')

Owner decision 2026-12-23: two exceptions are accepted. A request refused at once leaves no audit row. Attempt numbers can collide only when two servers rebuild a lost `gc/state` at the same time. Left: tests of two refusals in a row and of the row of a refused commit.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (8c0ec2ef0daf). Two accepted exceptions: a request refused at once leaves no row, and two servers can rebuild a lost state at the same time. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: ContentAddressedMetadataStorage.h:220-222 now says a refused rebuild 'installs no baseline' (the 'writes nothing' claim is gone, AC #1 looks done); Gc/CasGc.cpp:5270-5276 still sets rep.refusal for the lost gc/state CAS and the GcRebuild cas_log event is emitted at :5287. Changes: description: Update paragraph appended. Pointers stale: CasGc.cpp:4561-4588 moved (rebuild now ~:5270-5290). Would settle it: whether a refused rebuild now leaves an audit record (AC #2) and whether attempt numbers come from lease.seq (AC #3); neither was traced.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S -> M (label updated). Estimate: 3–5 d within CAS-506.
Assessment: size S -> M, estimate 3–5 d (bucket 1w), complexity high, risk low -> high, certainty high.
Recommendation: merge into CAS-506: Carry the rebuild result and attempt reservation requirements into the exclusive CLI, with an independently shippable contract clarification if needed. (merge target: CAS-506; no status or dependency changed, the merge is for the owner)
Finding: Late refusal leaves runs and seal with no terminal event. Give-back resets the counter, so lease.seq alone cannot fix reuse.
Remaining work: Document pre-write refusal, claim and catalog side effects, unadopted residue, and lazy retention. In CAS-506's exclusive CLI, render one structured terminal result per admitted invocation with outcome, refusal or exception reason, and attempted generation and reservation when assigned. Preserve nonzero return and the original exception, and ensure diagnostic handling cannot reclassify a committed baseline.
Links: CAS-506 supplies exclusive admission and removes SQL (owner decision, November 19 zero-proof spec lines 238–241). Coordinate absent-state provenance with CAS-44 and corrupt-state admission with CAS-141. CAS-270 owns checked numeric minting.
Owner questions: 1. Is one structured CLI result captured by the operator sufficient for audit, or must the tool also persist an independently retained record if it exits or dies before output?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-142
---
<!-- COMMENTS:END -->
