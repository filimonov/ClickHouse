---
id: CAS-421
title: Show and document when CAS permits packed parts
status: To Do
assignee: []
created_date: '2026-10-23 01:50'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:low'
  - cas
  - 'area:testing'
  - 'complexity:large'
  - 'confidence:plausible'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
dependencies: []
priority: low
type: task
ordinal: 524000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A CAS disk can silently select a full part when packed parts are disabled.

**Example.** An operator cannot see the effective `allowsPackedParts` capability or the downgrade in the requested signals.

**Goal.** Expose the decision, clarify the setting, and cover cross-replica and lifecycle cases.

**Details.**

- The current configuration already documents the destination disk rule and readability of existing `Packed` parts. Check each listed test and documentation gap before implementation.

Historical task details follow. Later evidence above corrects any stale claims.

From the packed-parts review (tmp/review3/REPORT.md items 8 and 10).

- Observability: the Packed->Full downgrade is silent (no log line, nothing in system.disks shows allowsPackedParts).

- Docs: cas_allow_packed_parts gates INSERT/merge/mutation output only; fetch, ATTACH PARTITION FROM, MOVE, restore and relink preserve Packed (docs list only some); a table's min_bytes_for_full_part_storage has no effect on a CAS disk without the key; the unprefixed legacy spelling allow_packed_parts is accepted by new binaries and ignored by old ones, so 'an older binary rejects the key' holds for the cas_ spelling only; the destination-disk rule is written three times.

- Tests missing: replicas disagreeing on the setting (fetch of a Packed part by a replica with it off; merge/mutation on disagreeing replicas, hash_of_all_files compared), restart with the key removed while Packed parts exist, the Packed part left on a forbidding disk read back / CHECK TABLE / FREEZE / BACKUP, a merge of mixed Packed+Full sources, projections and skip indexes in the destination matrix, 05301 proving MODIFY SETTING took effect, GC/FSCK after DROP in the integration test.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A log line (and a system.disks column or cas_mounts column) makes the effective allowsPackedParts and each downgrade visible
- [ ] #2 configuration.md states the gate's scope once, lists the format-preserving paths, and drops the legacy-spelling upgrade claim
- [ ] #3 Two-node integration test with differing cas_allow_packed_parts: fetch, merge, mutation; hash_of_all_files equal across replicas
- [ ] #4 Stateless: Packed part on a forbidding disk survives restart, CHECK TABLE, FREEZE and BACKUP; mixed Packed+Full merge; projection + skip index in the destination matrix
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
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: docs/en/antalya/cas/configuration.md:98 and :164 still describe cas_allow_packed_parts as written in the task; tests/integration has test_packed_io only, none named for cross-replica packed. Changes: area set to testing; size unset -> large (L): log/column, doc edit, two-node integration test, stateless matrix; risk set to low; confidence set to plausible; impact:operability; type unset -> task: mixed docs, tests and a small observability change; priority unset -> low: no priority set; gaps in coverage, no failure observed. Size: L. Links: Related to CAS-419 (same review, items 5 and 9) and CAS-420; split into observability+docs and tests before work. Would settle it: Which of the four acceptance groups already exist; the task mixes observability code, docs and two test suites.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: L (unchanged). Estimate: 5–7 working days.
Assessment: size L, estimate 5–7 working days (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: rewrite the task: Split the observability and documentation work from the replication contract and the remaining lifecycle regression tests.
Finding: The move and disabled merge matrix partly exists. Equal final hashes can hide a mismatch followed by fetch.
Remaining work: Land the doc edit and one per-disk capability column in `system.disks`, which can use the same wrapper-aware disk call as the chooser. Put a Debug event at actual downgrade decisions alongside CAS-419, carrying operation/part and effective destination, with enabled/disabled and wrapper controls.
Links: Coordinate decision logging and the format-preserving clone test with CAS-419. CAS-420 overlaps borrowed projection transactions, with a separate invariant. CAS-260 owns create-only shadow publication. The doc correction is a stabilization candidate.
Owner questions: 1. When heterogeneous replicas normalize the same operation differently, should both locally publish their disk-selected format if logical checksums agree, or should one producer's physical format be fetched as the canonical result?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-421
---
<!-- COMMENTS:END -->
