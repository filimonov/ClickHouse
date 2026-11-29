---
id: CAS-144
title: Establish whether GC rebuild is safe with live writers
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'area:mounts'
  - 'complexity:medium'
  - 'risk:high'
  - 'confidence:contested'
  - 'needs:decision'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - programs/disks/CommandCaGcRebuild.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
documentation:
  - docs/en/sql-reference/statements/system.md
  - docs/en/antalya/cas/architecture/garbage-collection.md
priority: medium
type: spike
ordinal: 186000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The safety of rebuilding GC state while servers publish data has not been established.

**Why.** An operator can run `SYSTEM CAS GC REBUILD` while other servers write to the pool.

**Goal.** Prove that this is safe or enforce an appropriate interlock at both entry points.

**Details.**
- Current review: The entry points exist, but code inspection alone did not establish whether a concurrent publish can lose an edge.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - The offline `clickhouse-disks cas-gc-rebuild` checks only that its own disk is opened read-only (`programs/disks/CommandCaGcRebuild.cpp`).
  - It never looks at other servers' mount leases, and its comment says it "must never claim the live server's mount".
  - `SYSTEM CAS GC REBUILD` runs the same `rebuildBaseline` on a live server by design (`ContentAddressedMetadataStorage::runGcRebuildNow`), with writers active on that and other nodes.
  - The rebuild's only exclusion is the GC lease with no steal (`Gc/CasGc.cpp:4200-4210`); it throws retry-later if it "lost authority before the catalog settled".
  - So either the rebuild is already safe against concurrent publishes, which makes the CLI caveat and a mount interlock unnecessary, or both entry points share a gap.
  - The source calls it a real safety gap in a destructive tool, but no reproduction exists.
  - Provenance: BACKLOG/gc.md [gc-rebuild-lease-interlock].
  - Contested because the SQL entry point runs online on purpose.
  - Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A written argument, reviewed, states whether a publish racing the rebuild's catalog cut and hot LIST can lose an edge
- [ ] #2 If unsafe: both entry points refuse while any foreign mount lease is live, with a test; if safe: a test races a publish against a rebuild and the docs drop the caveat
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
- First recorded: 2026-08-04 (f08734d17df, by 'gc-rebuild-lease-interlock')

2031-triage CAS-004: residual = offline `clickhouse-disks cas-gc-rebuild` has no mount-lease interlock against a live writer; the server-side `SYSTEM CAS GC REBUILD` holds the live GC lease and condemns nothing (ledger `docs/superpowers/cas/2031-triage.md#cas-004`).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:27
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: programs/disks/CommandCaGcRebuild.cpp:23-57 still only requires a read-only-opened disk and relies on rebuildBaseline's own lease check; no foreign mount-lease check; no written argument or race test found (task has needs:decision, confidence:contested). Changes: none. Links: CAS-44 depends on this answer (cold vs hot LIST during rebuild). Would settle it: the reviewed safety argument (AC #1) or a rebuild-vs-publish race test; not searched for under another name. Owner question: Is GC REBUILD safe against concurrent publishes (argument + race test) or does it need a foreign-mount-lease interlock?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> duplicate (high), CHANGED: the November 19 owner decision requires exclusive CLI rebuild and removes SQL, with implementation tracked in CAS-506.
Size: M (unchanged). Estimate: 1.5–2.5 days within CAS-506.
Assessment: size M, estimate 1.5–2.5 days (bucket 2-3d), complexity high, risk high, certainty high.
Recommendation: merge into CAS-506: Carry the cut-by-cut safety argument and writer exclusion tests into the exclusive rebuild change. (merge target: CAS-506; no status or dependency changed, the merge is for the owner)
Finding: The owner chose exclusive CLI repair. Current GC exclusion is separate from writer fencing and only admits claimable state.
Remaining work: Replace old AC #2 with the exclusive CLI contract. Review the argument for per-life replay, missing hold provenance and late writes in CAS-506. Pin running-member refusal on a claimable GC state before any repair write, verify restart or mount entry during the repair cannot invalidate exclusivity, then rebuild a stopped pool with history and assert adopted edges/cursors, retained refs and real post-restart rounds.
Links: CAS-506 owns implementation and supersedes this decision. CAS-44 still owns adopted-seal proof, CAS-141 corrupt-state admission, CAS-142 attempt allocation, and CAS-145 the recovery soak.
Owner questions: 1. For CAS-506, should tooling enforce a restart block across the entire pool, or is an explicit operator stop/restart interlock plus observed fencing and exact rechecks the supported contract?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-144
---
<!-- COMMENTS:END -->
