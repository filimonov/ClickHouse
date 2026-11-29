---
id: CAS-542
title: "Keep a removal lane closed when GC uses an old catalog cut"
status: To Do
assignee: []
created_date: '2026-11-27 00:32'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:medium'
  - 'risk:high'
  - 'needs:repro'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
priority: high
type: bug
ordinal: 647000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection (GC) can reopen a namespace while its removal is in flight.

**Example.** An old catalog cut can detach a closed runtime; a publisher can then acknowledge writes before `Live -> Removing` lands.

**Goal.** Keep that runtime closed until removal is safely resolved.

**Details.**
- Evidence and scope: `CasRefLedger::reconcileCatalogCut` (called from `Gc::listRefPrefix` through `Pool::reconcileRefCatalogCut`) selects the current runtime and treats absence from an earlier catalog cut as proof that the life was removed. Sequence: GC reads a catalog cut; a namespace absent from that cut is created and its removal starts; the `Live -> Removing` `PUT` is in flight and the lane is closed. GC then detaches the closed runtime and drops its admission latch. A concurrent publisher reads the still-`Live` row, installs an open runtime of the same life, recovers it and acknowledges writes before the `PUT` lands. Ref-log writes do not change the catalog ETag, so nothing refuses the `PUT`.
- Consequence: loss of acknowledged writes. A cold reader sees the life `Removing`, and terminal removal retires the refs those writes added. Needs only ordinary request delay and concurrency, no remount.
- Exists before PR 2970 (at base). PR 2970 keeps the lane closed after any sent removal write; this path bypasses that latch.
- Fix direction: use an older cut only to latch positive `Removing` evidence. Before detaching on absence, pin the exact runtime and require a catalog observation taken after it was selected; invalidate that runtime by identity.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md` (must fix 1).

Related: CAS-454 (a late `Live -> Removing` copy after a remount).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest pauses GC after its catalog cut, then creates a namespace absent from the cut. Hold its `Live -> Removing` `PUT` and resume GC. The runtime stays closed and no write is acknowledged; the test fails before the fix.
- [ ] #2 An earlier cut cannot detach the selected runtime. A later cut still detaches a life the catalog no longer names.
- [ ] #3 Terminal removal of a life retires no ref acknowledged after its `Live -> Removing` write was sent
<!-- AC:END -->
