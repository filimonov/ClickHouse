---
id: CAS-411
title: Strengthen tests for owner moves and replicated parts
status: To Do
assignee: []
created_date: '2026-10-22 07:59'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:replication'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies:
  - CAS-346
references:
  - tests/integration/test_cas_ref_move_compat/test.py
  - tests/integration/test_cas_early_commit_restart/test.py
priority: medium
type: task
ordinal: 514000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Strengthen tests around owner moves, restart and partition commands.

**Why.** The original review found several missing or weak oracles.

**Goal.** Verify restart recovery and the remaining lifecycle outcomes with focused tests.

**Details.**

- The throwing audit-sink test is implemented. The owner deprioritized old-node compatibility testing because mixed 26.6/26.8 operation is unsupported.

Historical task details follow. Later evidence above corrects any stale claims.

Gaps left by the owner-Move series on `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8).

- (1) No test kills the server after `renameParts` landed the `Move` and before the Keeper multi on a Replicated CAS table; `test_cas_early_commit_restart` pauses before the rename. Expected: 'unexpected part' at load, no ack, the ref dropped at the final name, clean FSCK, a retry lands.

- (2) `test_cas_ref_move_compat` asserts only that 26.6.4 refuses to mount a generation-2 pool; it does not wait several GC intervals on the still-mounted 26.6.4 node over a Move-bearing log and assert its GC log/state, nor that it keeps serving reads of a namespace it does not own.

- (3) 05389 checks only the two `detached/` moves (DETACH publish counts and 'ATTACH adds no publish' are unasserted); 05387 does not check the `r2` row count; 05388 uses a lower bound on the part count.

Provenance: umbrella review of the owner-Move series, 2026-10-22 (tests perspective #11, deep audit #15); `tmp/clean/umbrella_review.md` sections 'Needs verification' and 'Tests to add or strengthen'.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Integration test: kill after the Move, before the Keeper multi; after restart count() is 0, the final-name ref is gone, FSCK is clean, the retried INSERT lands
- [ ] #2 `test_cas_ref_move_compat` asserts the 26.6.4 node's GC over a Move-bearing log and its reads of a foreign namespace after the raise
- [ ] #3 05389 asserts DETACH publish counts and zero publishes on ATTACH; 05387 asserts the `r2` row count
- [ ] #4 gtest: `moveRefIfMatches` onto a destination with a precommit leaked by an interrupted publish in the same epoch (`CAS_OWNERSHIP_CONFLICT` until the stale-precommit sweep); the test states the sweep horizon it relies on
- [ ] #5 05387: replicated `OPTIMIZE` oracle stays `published_under_final_name 1, moves 0` (a replicated merge renames inside the open storage transaction and commits once under the final name)
- [ ] #6 One stateless oracle per partition-command family newly admitted on CAS without a whitelist: REPLACE PARTITION FROM, MOVE PARTITION TO DISK/VOLUME, FETCH PARTITION, FREEZE/UNFREEZE, DROP DETACHED, ATTACH PART — each with the `SYSTEM CAS FSCK` epilogue of 05388
- [ ] #7 05386 stops merges on `t_src` before its INSERT and asserts the part count before `ATTACH PARTITION FROM`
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
2026-10-22: 05390 no longer masks an ALTER failure (`grep -o | head -1` removed), 05386–05392 carry `no-random-settings, no-random-merge-tree-settings`, and 05387 gained the replicated-merge oracle (branch commit after 721d7dea775). AC #2 (old-node GC in the compat test) is deprioritized by the owner: 26.6/26.8 coexistence is not a supported mode, upgrade = stop all 26.6.x first.

2026-10-23 (third umbrella review): no test can reach the new `LOGICAL_ERROR` in `MergeTreeData::Transaction::commit` (it needs a producer that skips the early commit; a gtest would need a `MergeTreeData`); accepted as untested. The compat-test extensions (readonly mount keeps floor 1; old node GC over a Move) stay deprioritized by the owner.

Review 2026-10-23 (tmp/review2/REPORT.md): add a test with a throwing event sink for the moveRefExact and dropRefExact audit sites (emitAuditBestEffort must not fail the durable mutation); the LockMemoryExceptionInThread in dropRefIfMatches/dropRefBestEffort has no test. Staged-source conflict paths now have RenameOfStagedEditConflictsWhenBaseWasDropped/Republished and RenameCommittedRefConflictsWhenSourceNamesAnotherManifest.

Audit-sink test done on the draft branch: CASPartFolderAccess.AuditSinkFailureDoesNotFailTheDurableMoveOrDrop (a throwing sink; Move and drop still land; both events reach the sink). Note: Pool::emitEvent already swallows sink exceptions ('Content-addressed audit event sink threw; the event was dropped'); emitAuditBestEffort is the second layer that also covers event construction.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: task notes: AC #5 delivered (05387 replicated OPTIMIZE oracle), audit-sink gtest delivered, AC #2 deprioritized by owner; in the 26.8 worktree tests/integration/test_cas_ref_move_compat has no test.py, test_cas_early_commit_restart has only the before-rename kill test. Changes: none. Pointers stale: tests/integration/test_cas_ref_move_compat/test.py does not exist in the cas-pr1 worktree (directory has no test.py). Would settle it: which of AC #1, #3, #4, #6, #7 are still open after the 2026-10-22/23 notes; AC #2 should be dropped or restated per the owner's deprioritization.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged: AC #2 already got an old-GC test on the base and that fixture was deliberately removed on intent HEAD; AC #1 needs a detached-part oracle.
Size: M (unchanged). Estimate: 3–4.5 d.
Assessment: size M, estimate 3–4.5 d (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Prioritize the replicated restart cut and the missing assertions, and scope migration and partition-command qualification separately.
Finding: The 26.8 base had the old-GC test. Intent HEAD removed it, and restart can detach the unexpected final part.
Remaining work: Extend the restart suite with Keeper and a deterministic pause immediately before the multi. At the pause prove the final ref and absent Keeper part/block record, then kill and verify no acknowledgment. On restart assert the exact active/ignored disposition. Seed enough acknowledged rows for the default sanity check and assert the unchanged baseline, or test the zero-row oracle under an explicit permissive ratio.
Links: CAS-346 shipped the owner move; CAS-475 overlaps the retired mixed-version fixture; no downstream blocker found. The SQL-oracle patch can be a stabilization commit on its own.
Owner questions: 1. Should the restart test require the stock startup path with acknowledged seed rows, or explicitly allow an empty baseline with a raised wrong-parts ratio? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-411
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н7, gate G1: no silent wrong result or data loss).
What a user meets: An operation reported an error but its reference is durable: a part comes back after a restart (a duplicate on MergeTree, a detached part on Replicated).
Trigger and evidence: Mechanism found by reading the code; data loss or duplication was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Strengthens the owner-Move tests: crash after `Move` before the Keeper multi, old-node GC in the compat test. Other tasks of the item: CAS-417, CAS-113, CAS-395.
Needs: An experiment: the failure matrix of CAS-395 on 26.8.
---
<!-- COMMENTS:END -->
