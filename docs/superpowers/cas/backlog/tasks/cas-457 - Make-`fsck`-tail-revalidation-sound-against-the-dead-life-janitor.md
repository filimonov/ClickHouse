---
id: CAS-457
title: Avoid false fsck chain errors during namespace cleanup
status: Done
assignee: []
created_date: '2026-11-11 17:18'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'area:gc'
  - 'origin:review'
  - 'risk:low'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies:
  - CAS-448
priority: low
type: bug
ordinal: 561000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker may report a broken chain while a dead namespace is being removed.

**Example.** If stream keys disappear before `_ckpt`, an unchanged checkpoint could make a missing tail look corrupt.

**Goal.** Make the revalidation sound even when cleanup overlaps the scan.

**Details.**
- The unconfirmed-delete path still needs an end-to-end trace before the proposed failure is established.
- Historical task detail and provenance follow:

After CAS-448 `checkRefStream` rereads `_ckpt` when a tail log is absent and reports `ChainBroken` when the etag is unchanged. That premise holds for ref cleanup, which advances `_ckpt` before it deletes. The dead-life janitor (`CA/Gc/CasNamespaceJanitor.cpp`) also deletes `stream/<life>/_log` and `_snap`, and deletes `state/<life>/_ckpt` with an exact-token delete. `fsck`'s catalog cut can be older than the row's erase. Soundness then depends on the `_ckpt` delete landing first. Today that follows from LIST order (`namespaceStateRootPrefix` sorts before `namespaceStreamRootPrefix` in `Formats/CasLayout.h`), which is not a stated requirement. If the `_ckpt` delete is skipped or unconfirmed while stream keys are deleted, `fsck` reports a false `ChainBroken` for a namespace that is being removed. The janitor's unconfirmed-delete path was not traced end to end.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Trace of the janitor's delete order and its unconfirmed-delete path, with file and function names
- [ ] #2 Either the revalidation also rereads the catalog row and maps a changed or absent row to `Unchecked`, or the janitor's `_ckpt`-first order is a stated and tested requirement
- [ ] #3 A gtest runs `fsck` against a namespace whose stream keys the janitor deleted while `_ckpt` is still present, and sees no `ChainBroken`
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
2026-11-17: CAS-448 is done: the `_ckpt` re-read of 4848f49e21f (PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e)) covers the base and the tail. The catalog-row re-read of criterion 2 is not done.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (2503a1cc5d85). A gtest runs `fsck` against a namespace whose stream keys the janitor deleted while `_ckpt` is present; the order is a tested requirement. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task note 2026-11-17: CAS-448 done, catalog-row re-read of criterion 2 not done; no catalog-row reread found in cas-pr1 CasFsck.cpp near the tail revalidation. Changes: none. Would settle it: janitor delete order (AC #1 trace) not read; a tested _ckpt-first requirement may already exist.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: 26.8 confirms the life after replay and suppresses stale findings; the real-janitor fixture remains open.
Size: unset -> S (label updated). Estimate: 3–5 h; 26.6 port 1–2 d.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Keep the end-to-end janitor regression and make any 26.6 support a separate release decision.
Finding: 26.8 drops stale findings through a post-walk catalog cut. Existing coverage simulates stream deletion and never invokes the janitor.
Remaining work: Add the literal AC3 regression in `gtest_cas_fsck.cpp` using the first-tail-GET hook and a real `NamespaceJanitor::runOnePage`. Erase the old life, deterministically refuse only the exact checkpoint delete via a mismatch or injected nonretryable failure, and assert both that the checkpoint token survived and that the log is absent. Require zero `ChainBroken` and a janitor-pending life, so merely skipping the walk cannot pass.
Links: CAS-448 delivered checkpoint-token revalidation on 26.8. The shared walk and post-walk confirmation came with the CAS-487/488 work. The 26.8 fixture and docs fit one stabilization commit.
Owner questions: 1. Keep this as 26.8 regression coverage only, or schedule a 26.6 backport of the catalog confirmation?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-457
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, broad exposure).
Workaround: Rerun fsck.
Consequences: A live fsck can report false corruption racing the dead-life janitor.
Exposure: Operator tool (fsck) during GC.
Fix: 1-2 days for a 26.6 port.
Effect on this task: The 26.6 backport is dropped; the 26.8 regression continues.
---
<!-- COMMENTS:END -->
