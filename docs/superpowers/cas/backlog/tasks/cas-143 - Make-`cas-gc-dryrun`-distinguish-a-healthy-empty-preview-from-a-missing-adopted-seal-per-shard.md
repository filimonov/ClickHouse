---
id: CAS-143
title: Describe the GC dry run output and statuses in its help text
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-19 00:15'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:tooling'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - programs/disks/CommandCaGcDryRun.cpp
documentation:
  - docs/en/antalya/cas/operations/debugging.md
priority: low
type: bug
ordinal: 185000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The dry run reports a pool-wide total but does not break candidate counts down by shard.

**Example.** `cas-gc-dryrun` prints `preview_deletes=0` for an empty preview.

**Goal.** Show the status and candidate count for each shard while retaining corrupt-seal detection.

**Details.**
- Current review: Gc/CasGc.cpp:5983-6000 and programs/disks/CommandCaGcDryRun.cpp:43-61 already report a missing seal; per-shard counts remain absent.
- Correction: The old empty-preview claim is obsolete. A missing adopted seal now sets `SealMissing`, and the CLI throws `CORRUPTED_DATA`. The remaining request is per-shard counts.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - At the earlier review, `Gc::previewDeletes` returned an empty list both for an absent `gc/state` (`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp:4613-4615`) and for an absent adopted seal (`:4625-4627`, "Absent seal => no candidates").
  - A regular round treats a missing adopted seal at generation > 0 as `CORRUPTED_DATA`.
  - `clickhouse-disks cas-gc-dryrun` then printed `preview_deletes=0` for all three cases (`programs/disks/CommandCaGcDryRun.cpp`).
  - The dry run is read-only and never authorizes a delete, but then reported a disaster as "nothing to do".
  - Provenance: BACKLOG/gc.md#gc-dryrun-silent-on-damaged-state (2031-triage CAS-095).
  - Same function as CAS-12; do both in one change if convenient.
  - Verified 2026-09-26 against d4be7f7045a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest per case checks the reported status
- [ ] #2 The CLI description states what the command previews and what the status means
- [ ] #3 Preserve the healthy, no-baseline and missing-seal statuses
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
- First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-095')

2026-12-01: per-shard candidate counts moved to CAS-597. This task is now the help text; the status checks already hold at 8369d42aab3f.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 606d6805a3d9; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

The `cas-gc-dryrun` help text was rewritten by the introspection series (`programs/disks/CommandCaGcDryRun.cpp:27-44`). Source commit `1d859fc56c76` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGc.cpp:5305-5325 previewDeletes still comment-documents 'Absent seal => no candidates' and returns an empty preview when readFoldSeal finds none; the CLI (programs/disks/CommandCaGcDryRun.cpp:47-54) prints refused_shards but has no healthy / no-baseline / seal-missing status. Changes: none. Links: same function as CAS-12. Pointers stale: CasGc.cpp:4613-4627 moved to ~:5305-5325; a refused_shards field now exists (CasGc.h:496) for run-read refusals only, which narrows the gap but does not cover a missing seal.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Add an explicit read-only snapshot verdict and per-shard counts so a damaged snapshot cannot look like successful convergence.
Finding: Missing seal looks empty. Confirm absence against gc/state before reporting it, and count only emitted rows per readable shard.
Remaining work: Add a typed snapshot result to `DeletePreview` for healthy, no baseline, missing adopted seal and unread. Classify absent state and generation zero as no baseline. For a positive generation, retain the exact seal key and generation/attempt on absence. Route absence through the existing state-token confirmation and bounded retry before reporting corruption. Keep per-shard refusal distinct from a pool-wide missing seal.
Links: No prerequisite. CAS-12 shares the result and CLI formatting. CAS-324 overlaps the convergence consumer and its handling of incomplete previews. Suitable as one stabilization commit if the read-only behavior and output compatibility are covered.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-143
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 2e2bd21fd10 'Fail cas-gc-dryrun when the adopted fold seal is missing'). An adopted fold seal absent between two matching `gc/state` tokens is `CORRUPTED_DATA` (exit 1); an absent seal under a moved `gc/state` is read again; the output has `snapshot=none|adopted`; gtests in `gtest_cas_fsck.cpp` and `test_cas_ref_snaplog` cover the exit status. Remains: the per-shard candidate counts of AC 1 (left out on purpose as scope creep) and a check of the CLI description of AC 3.
---
<!-- COMMENTS:END -->
