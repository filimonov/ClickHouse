---
id: CAS-83
title: Verify recovery and cost of single-drop part removal
status: To Do
assignee: []
created_date: '2026-07-15'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'theme:parity'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:2-3d'
milestone: m-2
dependencies: []
references:
  - CA/ContentAddressedTransaction.cpp
  - CA/Parts/PartFolderAccess.cpp
  - >-
    docs/superpowers/reports/2026-09-30-cas-part-removal-flow/01-removal-flow-map.md
  - >-
    docs/superpowers/reports/2026-09-30-cas-part-removal-flow/02-design-inputs.md
  - docs/superpowers/reports/2026-09-30-cas-part-removal-flow/03-yardstick-ab.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f2
  - docs/superpowers/cas/2026-09-16-msan-cas-s3-shard-budget-rca.md
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#open-questions
priority: medium
type: enhancement
ordinal: 118000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The single-drop removal path needs current recovery and cost verification.

**Why.** Ordinary CAS part removal now skips the `delete_tmp_*` rename and removes the ref directly.

**Goal.** Verify restart recovery and measure the remaining garbage collection intake.

**Details.**
- Historical description, before the current one-drop path.
  The old recovery criterion covered a crash between rename and removal: recovery must leave either the old part or no part.
  The original measurement target was to halve GC intake records per removal:
- Previously, part removal renamed the part to `delete_tmp_*`, which republishes the committed ref (`CA/ContentAddressedTransaction.cpp:1459`, `republishRef` in `moveDirectory`), and the next step deletes that ref.
  Each repoint costs a manifest PUT, a ref-log append, a `_ckpt` write, then in GC two manifest GETs, one more manifest delete and one more log record. otel.demo: 190,853 repoints/day, ~8% of PUTs, ~6% of GETs, a quarter of ref-lane mutations, a third of GC intake (audit F2).
  The same-transaction supersede-clear (T8) already elides it for unlink+rmdir in one transaction;
  the old cross-transaction removal flow did not.
  The ref lane, not store latency, is the bottleneck (748 ms of an 887 ms insert is queue wait, audit conclusion 1), and on the msan shard the per-part repoint grew from 0.83 s to 10.7 s median over four hours, so the elision removes queue load, not only requests.
  `concurrent_part_removal_threshold_for_remote_disk = 1` was an unapplied stopgap, not the fix.
  Schedule next to GC stage A (spec 10.6).
- Provenance: BACKLOG/gc.md [PART-REMOVAL-REPOINT] and #drop-path-head-of-line-and-repoint-ramp item 2 (ramp answered by audit conclusion 1: queue wait dominates).
  Roadmap §2 'Remove a part in one transaction' (now).
  Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Ordinary CAS part removal skips the `delete_tmp_*` rename and its manifest PUT, `_log` append, and `_ckpt` write.
- [ ] #2 Test restart recovery before and after the durable single-drop record: retain the old part or remove it.
- [ ] #3 Measure `CASRefRepoint` for `delete_tmp_*` and GC intake per removal on a current soak or stand; compare with the old near-zero and halved-intake targets.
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
2026-09-30 PR opened: https://github.com/Altinity/ClickHouse/pull/2452 (base antalya-26.6, head fix/antalya-26.6/cas-part-removal-one-drop-pr = fd7be6776a7). Diff: one 11-line hunk in `DataPartStorageOnDiskBase::remove`, test 05054, two docs files. Comment-only edits in CAS files were dropped at the owner's request (isolated upstream impact). Local gates on the same compiled code: gtest CAS* 2556/0, 49 stateless, 05054 x10. Next: CI on the PR.

2026-10-22, on `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8): a same-namespace rename of a committed part (`delete_tmp_*` included) is one ref-log `Move` with the manifest unchanged: no manifest PUT, no `_ckpt` write from the republish, one append + the later drop. The elision target on 26.8 is therefore one Move append per removal, not a repoint; re-measure on otel.demo after the 26.8 rollout before sizing the remaining work.

2026-11-07 audit: related merges: https://github.com/Altinity/ClickHouse/pull/2452 (41824f955e7, antalya-26.6, 2026-10-01), https://github.com/Altinity/ClickHouse/pull/2579 (003a998407b) and https://github.com/Altinity/ClickHouse/pull/2647 (d8d64d936e2) on antalya-26.8. Remaining: re-measure after the 26.8 rollout.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1 done: CAS part removal bypasses the `delete_tmp_` rename (`DataPartStorageOnDiskBase.cpp:1051-1058`); `05054_cas_part_removal_one_ref_drop` asserts no `delete_tmp_` events. Left: AC2 restart-recovery test around the drop (none found); AC3 stand measurement of `CASRefRepoint`/intake per removal. Priority high -> medium: the main defect is fixed or has a workaround.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task notes 2026-10-22/11-07: on 26.8 (PRs 2579 003a998407b and 2647 d8d64d936e2, both ancestors of the checked branch) the delete_tmp_ rename is one ref-log Move with no manifest PUT; the 26.6 one-drop fix 2452 (41824f955e7) is not in this branch. Changes: none. Pointers stale: AC1 and the description describe the 26.6 repoint (manifest PUT, _ckpt write); on 26.8 the cost is one Move append. Would settle it: otel.demo or soak re-measure of per-removal Move appends after the 26.8 rollout, to decide whether any elision work remains and what AC1 should say (it still demands no ref-log append).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: both release lines and intent HEAD already skip the rename for ordinary CAS part removal.
Size: M (unchanged). Estimate: 1–2 days.
Assessment: size M, estimate 1–2 days (bucket 2-3d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Record the shipped one-drop path and retain only targeted recovery and stand verification.
Finding: Both release lines skip the rename. Ledger drop replay is covered. SQL restart and current stand intake rates are open.
Remaining work: Mark AC1 delivered for both lines. If retaining a recovery gate, use the current one-drop seam. Add a CAS restart integration case with obsolete and active parts, deterministic stops before the drop create and after durable create before install, and verify original ref/readability when unsent, absence after replay when durable, and exactly one removal after retry. Reuse the ref-writer post-durable hook pattern.
Links: No implementation prerequisite. CAS-321 and CAS-287 can use the shipped one-drop baseline. CAS-29.12 needs a new manifest-read baseline and CAS-99 needs independent repoint attribution. CAS-286 owns batching the remaining drops.
Owner questions: 1. For AC2, does the ledger remount test satisfy the recovery gate, or is a SQL server restart matrix required?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-83
---
<!-- COMMENTS:END -->
