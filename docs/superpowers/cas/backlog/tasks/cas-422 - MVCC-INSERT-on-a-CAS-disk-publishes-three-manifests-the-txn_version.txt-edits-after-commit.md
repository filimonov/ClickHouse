---
id: CAS-422
title: "Reduce extra manifests for transactional inserts"
status: To Do
assignee: []
created_date: '2026-10-23 05:42'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - cas
  - 'area:write-path'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
priority: low
type: enhancement
ordinal: 525000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A transactional insert creates extra manifests for version metadata.

**Example.** A measured insert created 3 manifests for one part.

**Goal.** Avoid unnecessary edits or prove and test that they are needed.

**Details.**
- Measured on 2026-10-23 on antalya-26.8, using the owner-Move series and local object storage. `BEGIN TRANSACTION; INSERT ... 1000 rows; COMMIT` on a CAS disk produced `manifest_put=3`, `build_publish=2`, `ref_move=1`, `ref_repoint=1`, and `build_abort=1`.
- The part itself needs one manifest: publish under `tmp_insert_*`, then Move.
- The other two manifests came from writing `txn_version.txt` into the committed part. `storeVersionMetadata` and `appendCSNToVersionMetadata` made two edits to `all_1_1_0` within 1 ms. The first staged manifest was abandoned (`build_abort`); the second was published by repoint.
- Spec 2026-10-07 §9 expected 1 manifest after the commit-order change; the run produced 3. The oracle was `system.cas_log` on the test disk.
- The data and ref were correct. The observed issue was cost.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 One MVCC INSERT costs one manifest_put on a CAS disk, or the extra edits are shown to be necessary and the number is pinned by a test next to 05396
- [ ] #2 No build_abort for the version-metadata edit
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
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: No code changes found for the version-metadata edits: appendCSNToVersionMetadata still lives in generic MergeTree code (commit d6350c12225 area); no test in tests/queries/0_stateless/05396* or gtest_cas_* pins the manifest count of a BEGIN TRANSACTION INSERT. Changes: area set to write-path; size unset -> medium (M): change when txn_version.txt is written or batch it into the part publish, plus a pin test; risk set to medium; confidence set to solid; impact:cost; type unset -> enhancement: cost only; data and ref are right; priority unset -> low: no priority set; extra requests per MVCC INSERT only. Size: M. Would settle it: Re-measure cas_log events (manifest_put, build_abort) for BEGIN; INSERT; COMMIT on the current branch.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 d + gates.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: schedule: Remove the redundant scratch build on a committed inline-only rewrite and pin the resulting two-manifest MVCC path.
Finding: One atomic CSN rewrite still precommits a scratch manifest before repoint. Keep the CSN write and skip the redundant build.
Remaining work: For a captured committed base and only inline changes with no independent uploaded or adopted dependencies, skip the scratch precommit and let the guarded merged-tree repoint own publication. Keep fresh all-inline builds, nested scratch replacement, exact expected-base checks at both boundaries, and scratch protection for newly staged blobs and copied dependencies.
Links: CAS-177 owns retries and post-durable abandon failure. CAS-321.10 shares the redundant metadata rewrite seam. CAS-347 and CAS-485 concern temporary publish/Move ordering and are independent of this edit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-422
---
<!-- COMMENTS:END -->
