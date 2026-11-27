---
id: CAS-542
title: >-
  GC detaches a closed removal runtime on a stale catalog cut, so the same life
  reopens while its `Live -> Removing` write is in flight
status: To Do
assignee: []
created_date: '2026-11-27 00:32'
labels:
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
`CasRefLedger::reconcileCatalogCut` (called from `Gc::listRefPrefix` through `Pool::reconcileRefCatalogCut`) selects the runtime that is current NOW and treats absence from a catalog cut taken EARLIER as proof that the life was removed. Sequence: GC reads a catalog cut; a namespace absent from that cut is created and its removal starts; the `Live -> Removing` `PUT` is in flight and the lane is closed. GC then detaches the closed runtime and drops its admission latch. A concurrent publisher reads the still-`Live` row, installs an open runtime of the same life, recovers it and acknowledges writes before the `PUT` lands. Ref-log writes do not change the catalog ETag, so nothing refuses the `PUT`.

Consequence: loss of acknowledged writes. A cold reader sees the life `Removing`, and terminal removal retires the refs those writes added. Needs only ordinary request delay and concurrency, no remount.

Exists before PR 2970 (at base). PR 2970 keeps the lane closed after any sent removal write; this path bypasses that latch.

Fix direction: use an older cut only to latch positive `Removing` evidence. Before detaching on absence, pin the exact runtime and require a catalog observation taken after it was selected; invalidate that runtime by identity.

Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md` (must fix 1). Related: CAS-454 (a late `Live -> Removing` copy after a remount).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest pauses GC after its catalog cut, creates a namespace absent from that cut, starts its removal with the `Live -> Removing` `PUT` held, then resumes GC: the runtime stays closed and no write is acknowledged on that life; the test fails before the fix
- [ ] #2 Absence from a cut taken before a runtime was selected never detaches that runtime; a cut taken after it still detaches a life the catalog no longer names
- [ ] #3 Terminal removal of a life retires no ref acknowledged after its `Live -> Removing` write was sent
<!-- AC:END -->
