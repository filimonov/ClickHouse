---
id: CAS-311
title: Show stale writer bindings on the GC leader
status: To Do
assignee: []
created_date: '2026-09-26 14:44'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:gc'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
  - src/Common/ProfileEvents.cpp
  - utils/ca-soak/scenarios/cards/s12_s14_faults.py
documentation:
  - docs/en/antalya/cas/operations/monitoring.md
priority: low
type: enhancement
ordinal: 390000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Stale writer bindings can keep manifest bodies alive without a signal on the garbage collection (GC) leader. Only their writer cleans them.

**Example.** A writer is killed after `precommitAdd`, or dies again before its cleanup finishes. Its bindings remain, and the leader does not show how many are stranded.

**Goal.** Give operators a bounded indication of bindings from superseded writer epochs. Do not change the cleanup protocol.

**Details.**
- The stale-precommit sweep retries until clean and emits `precommit_reclaim` events. This fixed the 2026-07-13 S13 dangling-precommit regression. GC never mutates a writer's ref table.
- A live binding keeps its manifest body active for the orphan sweep. The former pointer `CA/Gc/CasOrphanManifestSweep.cpp:217-218` is now `CasOrphanManifestSweep.cpp:317-318`.
- `CASRefSweepDeferred`, `CASRefSweepRearmed`, and `CASRefStalePrecommitsReclaimed` count on the writer only. The former pointer was `src/Common/ProfileEvents.cpp:823-825`.
- Count bindings older than their server's current mount epoch and expose the count in the GC log or `system.cas_mounts`. A dead writer does not itself advance its epoch, so this comparison cannot identify every stranded binding.
- The orphan sweep reads one page per round, so a routine count is a sample, not a pool census. Distinguish superseded epochs, positively fenced epochs, and missing evidence. See `docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md`, section `CAS-311`.
- GC-side reclaim needs a spec revision of the responsibility boundary and is out of scope.
- Provenance: `utils/ca-soak/scenarios/BACKLOG.md#S13-20260713T172032-3`, `.superpowers/sdd/s13-triage-report.md` Q4 recommendation 3. Verified 2026-09-26 against `66087be0ffb` (`cas-gc-rebuild`) and `8d62c314ec1` (`altinity/antalya-26.6`). `CAS-52` covers undrained writer cleanup duties that pin the build floor. `CAS-358` changes sweep owner views.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A GC round reports a bounded count of sampled live bindings older than the server's current mount epoch, with coverage and incomplete-work indicators.
- [ ] #2 A test shows a superseded binding counted until it is reclaimed, and a never-remounted writer classified without claiming its epoch advanced.
- [ ] #3 Operator docs explain a persistent nonzero count and the action that clears it.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Gc/: CasOrphanManifestSweep.cpp:316 still reads getPrecommits() only to keep manifests active; grep for stale_precommit / dead_epoch / precommit_bindings in Gc/*.cpp finds no GC-side count of dead-epoch bindings. Changes: impact:operability. Pointers stale: CasOrphanManifestSweep.cpp:217-218 (precommit handling now at :316 and :657). Would settle it: Not checked whether the blob-intent rework changed the precommit model (the task's premise that bindings keep a manifest active at CasOrphanManifestSweep.cpp:217-218) or whether a counter exists outs….
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: an epoch comparison misses the never-remounted writer, and the paged sweep can report only a sample.
Size: S -> M (label updated). Estimate: 2–3 d for bounded sample.
Assessment: size S -> M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Specify a bounded leader sample and distinguish superseded epochs, positively fenced epochs, and missing evidence.
Finding: Killing a writer does not advance its mount epoch. Existing sweep recovery is a page sample, not a pool census.
Remaining work: Prefer a bounded sample in `planManifestCursorPage` from successful catalog-authoritative owner recoveries and the page's existing lease observations. Carry counts of bindings inspected, strict-older bindings, and unclassified bindings through `ManifestSweepResult` into `system.cas_gc_log.phase_metrics`, with coverage indicating a page sample, incomplete work, or no sample. Count exact binding pairs once per recovered life within a round.
Links: CAS-52 covers undrained current-epoch cleanup duties and the shared build floor, a distinct writer-side problem. CAS-358 changes the source of sweep owner views. No code prerequisite for a sample, though its meaning must survive CAS-358.
Owner questions: 1. Is the requirement a bounded routine sample, or an explicit pool-wide diagnostic that also finds bindings without manifest bodies? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-311
---
<!-- COMMENTS:END -->
