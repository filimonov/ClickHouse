---
id: CAS-29.6
title: List each namespace’s old reference objects during cleanup
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1w'
milestone: m-1
dependencies:
  - CAS-29.1
references:
  - CA/Gc/CasGc.cpp
  - CA/Pool/CasRefProtocol.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2429'
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#b2-cleanup-range
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f14
parent_task_id: CAS-29
priority: high
type: feature
ordinal: 112000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Reference-object cleanup depends on the GC round’s global listing. Old logs add to that scan until they are deleted.

**Example.** On otel.demo, 880,000 keys arrived per day while cleanup deleted 600,000.

**Goal.** Let cleanup list each namespace life’s own range. Preserve the existing safe deletion bounds.

**Details.**
- The following proposal predates the current per-life cleanup licence; the listing dependency remains.
- `Gc::cleanupRefObjects` (`CA/Gc/CasGc.cpp:3548`) plans from the fold-time `listRefPrefix` result, so it cannot outlive the
global LIST that B1 removes. Covered `_log` keys it fails to delete stay listed by every round and become janitor debris
at DROP: 880k new keys/day against 600k deleted under a 200k cap on otel.demo (audit F14), 4.6M keys listed per round.
B2: for every `Live`/`Removing` life whose checkpoint names a valid recovery triple, LIST `<life>/_log/` from the start and
stop at the first key above the bound, LIST `<life>/_snap/`, keep the existing rule of `planRefCleanup`
(`CA/Pool/CasRefProtocol.cpp:824`), and delete in chunks through `removeChunkWriteOnceOrOneByOne`. No cursor: deleted keys vanish.
Before reusing the LIST path confirm `max_keys` propagation into `S3ObjectStorage::iterate` (audit F6).

- Provenance: spec B2, motivated by BACKLOG/gc.md#covered-log-cleanup-aborts-on-catalog-etag ('why it matters beyond cleanup'). Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Keys below the bound are deleted in batches; a key equal to the checkpoint or above the durable cursor is never deleted
- [ ] #2 A second round with nothing below the bound issues one LIST per life and no delete
- [ ] #3 The phase has no input from the fold-time global listing
- [ ] #4 The `ref_object_cleanup` phase row in `system.cas_gc_log` carries `objects_deleted` and `objects_pending` (issue #2429 observability gap)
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `Removing` is 2026-06-07 (996d156fdfb); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-10-13: CAS-358's seed (spec §4.3) relies on planRefCleanup's rule, a log is deletable only when below both the _snap base and the fold cursor, to reconstruct the owner set at the cursor from _snap plus logs. Keep the rule unchanged when the listing changes; add a test that a log above the fold cursor is never planned.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: planRefCleanup(const RefTableListing & listing, ...) at Pool/CasRefProtocol.cpp:863 still plans from the listing; cleanupRefObjects still called from the fold (CasGc.cpp:1563). Changes: none. Links: depends on CAS-29.1 (already stated); overlaps CAS-29.1 note on 2026-10-12 (listing consumers). Pointers stale: CasGc.cpp:3548 and CasRefProtocol.cpp:824 moved (now :863 for planRefCleanup). Would settle it: not traced whether a per-life range LIST was added inside cleanupRefObjects.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–5 days.
Assessment: size M, estimate 3–5 days (bucket 1w), complexity medium, risk medium -> high, certainty high.
Recommendation: schedule: Land the post-commit range enumerator before removing the global ref scan from discovery.
Finding: Cleanup still uses the global scan. Split enumeration first and retain the exact checkpoint, cursor and lease guards.
Remaining work: In `cleanupRefObjects`, iterate the committed fold's `Live`/`Removing` cut rows with their exact sampled checkpoint and matching seal coverage. Retain the recovery validator, require the existing round gate, and construct life-specific log and snapshot prefixes in `Layout`. Reuse the prefix pager and exact key parser (`CA/Backend/CasRequests.cpp:639–654`, `CA/Formats/CasLayout.h:256–269,551–555`).
Links: Child of CAS-29. Reverse the listed CAS-29.1 dependency in implementation order or land both together. Preserve CAS-29.8's licence and CAS-29.13's paging behavior. Unblocks CAS-29.10 cleanup pacing.
Owner questions: 1. Accept up to one empty page per kind on an eligible quiet life, or require a one-request design with measured evidence that it avoids scanning the live log tail? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.6
---
<!-- COMMENTS:END -->
