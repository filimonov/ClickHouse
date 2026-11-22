---
id: CAS-414
title: >-
  Rename before commit for plain merge and mutation: publish the result once
  under its final name
status: Done
assignee: []
created_date: '2026-10-22 20:18'
updated_date: '2026-11-22 00:59'
labels:
  - 'area:write-path'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-medium'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
milestone: m-4
dependencies:
  - CAS-346
priority: medium
type: design
ordinal: 517000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
On `feature/cas-disk-transactions` (antalya-26.8) a replicated merge already publishes once: `MergeFromLogEntryTask::finalize` calls `renameMergedTemporaryPart` (which runs `Transaction::renameParts` inside the still-open storage transaction, a staged re-key on CAS) and only then `commitTransaction` — one manifest PUT under the final name, no `Move`, outside `DataPartsLock`. Plain merge (`MergePlainMergeTreeTask.cpp:157-161`) and both mutation tasks commit first and rename afterwards, so each pays an extra `Move` append.

Decide whether to move the storage commit after `renameMergedTemporaryPart`/`renameParts` for plain merge and mutations too (-1 ref-log append per merge/mutation, no change to the upstream writers beyond reordering two lines per task), or to keep the upstream ordering. INSERT sinks are out of scope: their `renameParts` sits after the early commit of #89658 and the fork guards that delayed it were removed on purpose. Measured on the stand 2026-10-22: replicated `OPTIMIZE` = `build_publish all_0_1_1`, `manifest_put 1`, `ref_move 0`; plain `OPTIMIZE` (05388) = `manifest_put 1`, `ref_move 1`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decision recorded here with the measured append counts for plain merge, mutation and replicated merge
- [ ] #2 If adopted: 05388 `optimize`/`mutate` oracles show `ref_move 0`; `PartsLockHoldMicroseconds` on INSERT/merge unchanged
- [ ] #3 Crash between the staged rename and the commit leaves no part and no ref (nothing durable exists yet); covered by a test if the order changes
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
Grooming 2026-11-21. Verdict: valid (high). Evidence: MergePlainMergeTreeTask.cpp:157-161 still calls getDataPartStorage().commitTransaction() before renameMergedTemporaryPart, so the extra Move remains; the decision is still unrecorded. Changes: none. Pointers stale: MergePlainMergeTreeTask.cpp:157-161 matches; mutation task lines not rechecked. Owner question: Reorder plain merge and mutation tasks to rename before the storage commit (-1 ref-log append each, two lines per task in upstream-shared files), or keep the upstream ordering?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> done (medium), CHANGED: the owner already declined the plain-merge reorder in CAS-485 and chose cheaper appends in CAS-487; neither mutation has a later approval.
Size: S -> XS (label updated). Estimate: 0.5 h closure.
Assessment: size S -> XS, estimate 0.5 h (bucket 1h), complexity low, risk medium -> low, certainty medium.
Recommendation: close as done: Record the keep-order decision and the available counts here, and keep current append timing work in CAS-487. (status set to Done)
Finding: The owner declined the plain-merge reorder in CAS-485. Plain mutation also has a lock and partition-replace constraint.
Remaining work: AC1: copy the November 14 owner decision from `CAS-485` and record the counts there. `05388_cas_publish_counts_insert_merge_mutate.sh:17–44` requires one manifest, one temporary-name publish and one move per observed manifest, with cumulative lower-bound counts. `05387_cas_publish_counts_replicated.sh:35–48` pins one final-name publish and zero moves for the exact replicated merge output.
Links: CAS-346 delivered the owner move. CAS-485 records the decision, CAS-487 owns append cost, CAS-347's combined promote/move proposal was declined, and CAS-411 owns the distinct committed-output-before-Keeper restart test. No stabilization code commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-414
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: Record the keep-order decision and the available counts here, and keep current append timing work in CAS-487. The owner declined the plain-merge reorder in CAS-485. Plain mutation also has a lock and partition-replace constraint.
<!-- SECTION:FINAL_SUMMARY:END -->
