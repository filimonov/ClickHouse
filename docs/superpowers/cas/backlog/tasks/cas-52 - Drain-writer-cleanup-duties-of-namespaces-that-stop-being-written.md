---
id: CAS-52
title: Drain abandoned writer cleanup without another write
status: To Do
assignee: []
created_date: '2026-08-22'
updated_date: '2026-11-27 00:36'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp
priority: medium
type: bug
ordinal: 62000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failed write can hold back garbage collection until the server restarts.

**Example.** If its namespace receives no later write, later orphan manifests across the mount may remain.

**Goal.** Drain cleanup duties in bounded time and report the actual shutdown cause.

**Details.**
- A part write whose precommit ended `Uncertain` or `Durable` hands a cleanup duty to the mount and keeps its build sequence active (`PartWriteTxn::~PartWriteTxn`, `CA/Pool/CasPartWriteTxn.cpp:153-168`).
  The only drain is `mutateRefsAfterWriterCleanup` (`CA/Pool/CasPool.h:1163-1167`), taken before the next ref mutation of the SAME namespace (`CA/Pool/CasPool.cpp:1990-2060`).
  GC, mount, FSCK and the snapshot publisher never drain;
  teardown only observes (`CasPool.cpp:1028`, `:1183`).
  Consequence: a namespace that is never written again holds its build sequence until process restart.
  That pins the mount's `min_active_build_sequence`, and `prefixEligibleUnder` (`CA/Gc/CasOrphanManifestSweep.cpp:538-551`) then refuses the orphan sweep for every later build of this writer epoch, in every namespace of the mount.
  The old unclean-farewell warning (`CA/Pool/CasMountRuntime.cpp:1144`) blamed "an unresolved ref-log PUT" even for an undrained cleanup duty.
  It now says `CAS store shutdown with an unresolved write` (`CasMountRuntime.cpp:1275`), but does not distinguish the causes.
- Provenance: BACKLOG/operability-and-introspection.md#writer-cleanup-single-drain (opus review M12);
  verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
- The source line numbers above are historical;
  see the current code cited in the review report.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A cleanup duty on a namespace that receives no further ref mutation is drained within a bounded time, and a test proves the build sequence is then retired
- [ ] #2 After that drain the orphan sweep can reclaim later builds of the same writer epoch
- [ ] #3 The unclean-farewell warning names the actual cause: unresolved ref-log PUT, undrained cleanup duty, or both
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
First recorded: 2026-08-22 (8b9cd77b94e, by 'writer-cleanup-single-drain')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 changes the drain this task extends. A refused insert into a closed lane no longer leaves a duty (`RefAdmissionRefusedException` in `PartWriteTxn::precommitAdd`), and the waits for the lane and for writer-cleanup duties in a drop use `Cas::waitStoppable`. Two residuals where a duty meets a closed lane and blocks every retried `DROP` are filed as CAS-544; a fix there (terminal removal discharges the duties of the admitted life) touches the same `Pool::drainWriterCleanupDuties`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasPool.cpp:1867 drainWriterCleanupDuties is called only via mutateRefsAfterWriterCleanup (CasPool.cpp:2214-2379); no GC/mount/timer drain exists; CasMountRuntime.cpp:1270 shutdown warning still says 'unresolved write'. Changes: none. Pointers stale: CasPool.h:1163-1167 now ~1262-1271; CasPool.cpp:1990-2060 now ~1857-1880 and 2214+.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3.75–4.75 d.
Assessment: size M, estimate 3.75–4.75 d (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: schedule: Give idle cleanup a bounded writer-owned drain and split the farewell diagnostic into a small stabilization commit.
Finding: The background snapshot bypasses the drain. Idle cleanup needs writer admission, and a higher floor helps rowless debris.
Remaining work: Add a writer-owned, fairly scheduled cleanup service driven by pending duties and bounded retry admission, independent of GC leadership and off the lease renewal thread. Reuse the serialized drain and exact binding removal, with a bounded background claim and a stop check between duties. Preserve foreground ordering and yield between bounded batches so a failing namespace cannot starve other names.
Links: CAS-311 observes dead-epoch precommits and is complementary. CAS-379/CAS-391 overlap exact life and generation capture. Coordinate shutdown with CAS-381 and request duration claims with CAS-343. No hard dependency on changing sweep eligibility.
Owner questions: 1. Should AC1 specify a healthy-store service objective of one mount renewal period plus one admitted settlement per idle namespace, or a separately configured cleanup service interval and backlog objective?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-52
---
<!-- COMMENTS:END -->
