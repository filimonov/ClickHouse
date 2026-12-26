---
id: CAS-315
title: Avoid false corruption alarms during GC view replay
status: To Do
assignee: []
created_date: '2026-09-26 14:47'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:observability'
  - 'area:ref-ledger'
  - 'confidence:plausible'
  - 'needs:repro'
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
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefProtocol.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasOrphanManifestSweep.cpp
  - src/Common/Exception.cpp
priority: medium
type: bug
ordinal: 394000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A handled change in a garbage collection (GC) protection view can produce a corruption alarm. The sweep retains data, but the alarm can mislead operators.

**Example.** The 2026-07-21 `f1f11` soak recorded `CORRUPTED_DATA value=1` for a missing `tmp-fetch` binding.

**Goal.** Reproduce the exact-removal race on the current reader. Classify transient checkpoint movement without hiding genuine corruption.

The historical explanation below is a hypothesis, not a proven current failure. The current reader retries checkpoint movement, but can construct the exception before deciding to retry (`CA/Pool/CasRefProtocol.cpp:926-933`). The sweep still retains candidates when its protection view is unavailable (`CA/Gc/CasOrphanManifestSweep.cpp:643`). `CAS-358` proposes removing that replay; it has not yet removed it from this tree.

**Details.**

On the f1f11 soak (2026-07-21) `system.errors` showed `CORRUPTED_DATA value=1`: "RefTableState: exact committed binding 'tmp-fetch_20260721_54511_54511_0' to remove is absent". It was not corruption.
`CasOrphanManifestSweep` built its protection view while a fetch-relink re-key was committing. The replay met the tmp-fetch removal op against a state that lacked the binding: a non-atomic snapshot plus log-tail cut, the same transient family as the B141/B144 fsck races. The sweep failed closed ("protection view unavailable; skipping") and deleted nothing.
At the 2026-09-26 review, both halves of the false alarm were in `cas-gc-rebuild` and `antalya-26.6`. Replay throws `CORRUPTED_DATA` for an absent exact removal (`CA/Pool/CasRefProtocol.cpp:282-288`). The sweep catches it and skips (`CA/Gc/CasOrphanManifestSweep.cpp:600-611`). The caught exception is never marked logged, so `Exception::~Exception` still writes it through `ForcedCriticalErrorsLogger` (`src/Common/Exception.cpp:282-296`), and `system.errors` counts it at construction.
`CORRUPTED_DATA` is a must-be-zero health signal for operators and the CAS health skill, so a handled transient poisons it.
Fix direction: a replay that builds a view for a reader (sweep, fsck, preview) treats a missing exact removal as an incoherent-cut signal and retries or skips without minting `CORRUPTED_DATA`. The writer-side strict throw stays.
Open point: the view is now anchored on the immutable `_ckpt` (`CA/Gc/CasOrphanManifestSweep.cpp:586-596`). Confirm that the cut is still reachable before changing the error class. If it is not, the fix reduces to not logging a handled exception as critical.

Provenance: utils/ca-soak/scenarios/BACKLOG.md:2978 (Investigations closed 2026-07-21, item 1) and :2969 (mid-soak snapshot, INVESTIGATE line). Same entry's GC-Finish fold-work gap is implemented by per-phase rows d412f85f749. Verified 2026-09-26 against 56bf63c9fa7 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest replays a view across a concurrent exact removal and gets a retry or skip outcome, with `system.errors[CORRUPTED_DATA]` unchanged and no `ForcedCriticalErrorsLogger` line
- [ ] #2 The writer apply path still throws `CORRUPTED_DATA` for the same op against its own state (existing test stays green)
- [ ] #3 Or: a written argument, with a test, that the `_ckpt`-anchored view can no longer produce the cut; then only the critical-log half is fixed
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
2026-10-13: CAS-358 removes the sweep's view replay, so the sweep half of this task (CasOrphanManifestSweep.cpp:600-611 catch) disappears with it. What remains: fsck and preview replays, and the fold's seed walk (CAS-358 §4.3), which walks only immutable objects from a validated _ckpt triple to the fold cursor. AC #3 (written argument that the cut is unreachable) is the likely close for the seed path.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Sweep half superseded: the sweep now walks immutable objects (`Gc/CasOrphanManifestSweep.cpp:600` `activeManifestKeys`), not a replay. Chain walk decides before it throws: `Pool/CasRefProtocol.cpp:928-936` returns `BaseMoved` if `_ckpt` moved. Writer-side throw stays (`CasRefProtocol.cpp:341`). No gtest for AC1; the generic `catch (const Exception &)` at `CasOrphanManifestSweep.cpp:622` still skips on any exception. Left: Test or written argument (AC3) for the fsck, preview and seed paths. Priority high -> medium: the main defect is fixed or has a workaround.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (4cbc68ece4ed). Keep open after the merge: a handled restart in `readCheckpointSnapshotBase` still counts `CORRUPTED_DATA` in `system.errors` and logs a critical line. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Pool/CasRefProtocol.cpp:338 still throws 'exact committed binding ... to remove is absent'; Gc/CasOrphanManifestSweep.cpp:637 still catches Exception around view build. Changes: impact:operability. Pointers stale: CasRefProtocol.cpp:282-288 (now :338); CasOrphanManifestSweep.cpp:600-611 (now ~:637). Would settle it: whether the _ckpt-anchored view can still meet the incoherent cut (task's own open point); needs a repro or a written argument.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: current recovery classifies moved checkpoints, but some restart paths first construct a corruption exception.
Size: S -> M (label updated). Estimate: 1.5–2.5 days.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Test the original exact-removal scenario against the current chain and qualify the known false telemetry from checkpoint movement.
Finding: Checkpoint movement can already restart the view, but missing-base and apply exceptions count before that decision.
Remaining work: Extend `gtest_cas_ref_protocol.cpp` with a real consecutive add/promote then exact removal, pausing across snapshot publication and cleanup. Cover both a coherent read and a vanished base with checkpoint movement, plus a stable corrupted base or invalid removal. Check the counter delta and logger source, and assert a sweep retains candidates when the view cannot be completed.
Links: CAS-358 stage 2 removes the sweep's owner replay. The current design drops the old fold-owned-set seed, so that proposed seed is no longer a prerequisite. Fsck and rebuild still share the reader. CAS-36's floor/cut ordering stays independent.
Owner questions: 1. If the live 26.6 line reproduces the false alarm, should it get a reader-only port or should this qualify 26.8 first?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-315
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: A corruption counter and critical log fire for a benign race.
Exposure: Fetch-relink under GC.
Fix: 1.5-2.5 days.
Effect on this task: The 26.6 reader-only port option is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
