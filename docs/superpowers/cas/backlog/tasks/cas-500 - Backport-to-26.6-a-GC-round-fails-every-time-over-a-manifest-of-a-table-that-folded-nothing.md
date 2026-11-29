---
id: CAS-500
title: "Backport the empty reference cursor GC fix to 26.6"
status: To Do
assignee: []
created_date: '2026-11-18 21:27'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:medium'
  - cas
  - gc
  - backport-26.6
  - 'area:gc'
  - 'risk:low'
  - 'confidence:solid'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:critical-candidate'
dependencies: []
priority: high
type: task
ordinal: 605000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** On 26.6, one empty reference cursor can repeatedly stop garbage collection (GC).

**Example.** An interrupted table creation can leave a cursor of `{0,0}`, causing a `LOGICAL_ERROR` exception.

**Goal.** Backport the zero-cursor fix and its tests to 26.6.

**Details.**
- The current checkout prints `none` for a zero cursor. Verify the 26.6 release before closing this backport.
- Historical evidence and scope: `manifestDeletionPremise` (`CA/Gc/CasOrphanManifestSweep.cpp`, line 549 on `antalya-26.6`) builds its retain message with `renderRefTxnId(cov.last_folded_ref_id)`.

The cursor is legally {0,0} for a live table whose ref log is empty (a table killed between `stageManifest` and its first `precommitAdd`); `renderRefTxnId` throws LOGICAL_ERROR on a zero id; the throw aborts the GC round; the sweep reads the last committed fold seal, so every following round fails the same way. Writes, DROP TABLE and GC REBUILD do not clear it; it ends only when a round's sweep does not reach that manifest (work budget). On a pool with few such tables GC stops pool-wide; debug and sanitizer builds abort.

Found by the overlap soak (`tmp/intents/soak/run-20261118-213413`); RCA `tmp/intents/reports/rca-reftxn-zero.md`.

Fixed on `work/antalya-26.8/cas-blob-intents` by `fa56fc5e67c` (print `none` for a zero cursor, three tests).

The same expression remains on `altinity/antalya-26.6` at line 549: backport the one-line fix and its tests.
<!-- SECTION:DESCRIPTION:END -->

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
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Fix fa56fc5e67c is an ancestor of cas-pr1's branch (26.8 side done). The task is the antalya-26.6 backport, which this worktree cannot show. Changes: area set to gc; size unset -> trivial (XS): one-line backport plus tests; risk set to low; confidence set to solid; impact:availability; type unset -> task: backport. Size: XS. Would settle it: Whether the one-line fix and its three tests are on antalya-26.6.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: CHANGED: local 26.6 source and test history confirm that the backport is still missing.
Size: XS -> S (label updated). Estimate: 1–2 h + gates.
Assessment: size XS -> S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Port the diagnostic fix and all three regressions to 26.6 in one commit.
Finding: The zero-cursor diagnostic still aborts GC rounds on 26.6. HEAD has the one-line fix and three regressions.
Remaining work: Port the sentinel-aware message and the three HEAD tests at `src/Disks/tests/gtest_cas_sweep_deletion_premise.cpp:218–268`: predicate class/message, cursor-page plus explicit namespace sweep, and repeated reclaiming rounds. On 26.6 the helpers `runRegularRoundReclaiming` and `seedFoldCursorForTest` already exist (`src/Disks/tests/cas_test_helpers.h:865,1255`).
Links: No task prerequisite or named successor. Scope is 26.6 only. Keep the orphan-sweep accounting fix separate.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-500
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: qualifies.
Workaround: None: writes, DROP TABLE and GC REBUILD do not clear it.
Consequences: Every GC round that reaches the manifest aborts before committing, so on a pool with few such manifests GC stops pool-wide and storage grows (debug and sanitizer builds abort).
Exposure: Any pool in the default configuration where a server dies (crash, OOM kill, restart) between a table's first manifest staging and its first precommit.
Fix: One-line message fix `fa56fc5e67c` on 26.8 plus three existing gtests, 1-2 h, diagnostic-only.
Effect on this task: Port `fa56fc5e67c` and its three regressions to 26.6 in one commit.
---
<!-- COMMENTS:END -->
