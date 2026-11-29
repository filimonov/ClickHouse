---
id: CAS-497
title: "Investigate orphaned blob markers on legacy pools"
status: To Do
assignee: []
created_date: '2026-11-17 23:48'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'origin:benchmark'
  - 'confidence:solid'
  - 'impact:cost'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - 'risk:medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies: []
priority: medium
type: bug
ordinal: 602000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Legacy garbage collection (GC) can leave small marker objects after deleting their blobs.

**Example.** A benchmark left 44 `.meta` objects after deleting 60,008 blob bodies.

**Goal.** Identify the cause and decide how supported marker-era pools should clean up.

**Details.**
- The deletion-intents protocol has replaced markers in current code.

The remaining decision concerns supported legacy marker builds.
- Historical evidence and scope: Benchmark on the base 0aa837e942e (antalya-26.8 after PR 2831), local RustFS 1.0.6: one INSERT of 340 Wide parts / 60,008 blob bodies, then DROP TABLE SYNC and 80 driven GC rounds (SYSTEM CAS GC RUN).

Every body was deleted after 3 rounds (1427 s), but 44 `.meta` objects stayed with no body and no later round removed them. Evidence: master/tmp/intents/bench/BEFORE.md, results/before/rep1/C/.

The marker protocol was replaced by GC-written deletion intents (spec docs/superpowers/specs/2026-11-17-cas-blob-deletion-intents-design.md), which removes the marker class and adopts orphan intents; this task originally asked whether released marker builds (26.6, 26.8 before the switch) need a fix or an fsck rule; the 26.6 fix option was subsequently dropped, and finds which path leaves the marker (candidates: a delete whose marker DELETE lost a race with a restamp; a batch delete partial failure).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The path that leaves a marker without a body is identified from cas_gc_log / blob_storage_log of the benchmark or reproduced in a gtest
- [ ] #2 Decision recorded: fix in the marker builds, or leave to the migration tool's marker removal (step M9) and cas-fsck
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
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: `.meta` marker code is still present in the intents worktree (Gc/CasGc.cpp, Gc/CasBlobInDegree.cpp, Formats/CasLayout.h); AC#1 path is not identified in the task. Changes: size unset -> medium (M): investigation plus a decision, maybe a fsck rule; impact:cost; type unset -> bug: orphan markers stay after GC on released marker builds. Size: M. Would settle it: the path that leaves the marker, read from cas_gc_log / blob_storage_log in master/tmp/intents/bench/results/before/rep1/C, and whether the deletion-intents switch has merged.
---

author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21 (addendum): added risk:medium.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the archive points to skipped cleanup after body DELETE settlement, and intent HEAD has removed the marker protocol.
Size: M -> S (label updated). Estimate: 0.5–1 d, +1.5–3 d if ported.
Assessment: size M -> S, estimate 0.5–1 d (bucket 1d), complexity medium, risk medium, certainty high.
Recommendation: needs owner decision: Use the implemented migration cleanup for upgrading pools and decide whether supported marker pools need a release-side fix.
Finding: 44 body settlements skipped marker cleanup. Lost-reply retry is plausible; exact per-key wire evidence is missing.
Remaining work: For AC1, reproduce remove-then-lose-reply and retry-as-`Mismatch` on a legacy build, or recover raw key/status logs. In the release regression, run the real pending-redelete path, assert exact body absence and a surviving marker after a committed round, then show a later round cannot rediscover it. Pin a genuine republish control and a changed marker control using `gtest_cas_gc_meta_writer.cpp` (26.8 :193, :245, :287).
Links: CAS-410 and CAS-490 concern reaching generation 4. Cleanup is already implemented once the floor is raised. CAS-439 is a separate legacy marker PUT incident. A focused legacy regression can stand alone.
Owner questions: 1. Should supported pre-intent pools receive a cleanup fix on 26.6, the 26.8 marker line, both, or use the existing advisory and migration cleanup?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-497
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: The existing fsck advisory and migration cleanup.
Consequences: Legacy GC can leave a small marker object behind a reclaimed body.
Exposure: Marker-era pools.
Fix: Unscoped release fix, 1.5-3 days.
Effect on this task: The 26.6 fix option is dropped; the decision remains for the 26.8 marker line.
---
<!-- COMMENTS:END -->
