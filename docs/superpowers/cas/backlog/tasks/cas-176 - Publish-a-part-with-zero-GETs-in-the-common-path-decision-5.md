---
id: CAS-176
title: Verify the remaining part-publish request reductions
status: To Do
assignee: []
created_date: '2026-08-03'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'area:ref-ledger'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'needs:decision'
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
  - 'risk:low'
  - 'estimate:2-3d'
milestone: m-2
dependencies:
  - CAS-176.4
references:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f31
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f30
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f20
  - docs/superpowers/cas/umbrella-roadmap.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: medium
type: feature
ordinal: 229000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Part publication used several serial object-store reads and made other writes wait.

**Example.** The September otel.demo canary measured 389 ms per publish, including 125 ms in reads.

**Goal.** Verify current request costs and finish the remaining cache and exception-path decisions.

**Details.**
- The earlier stage-1 1.59x figure predates `_ckpt` and is not the requested current measurement.
- Correction: PR 2831 (`0aa837e942e`) shipped warm read cuts. A healthy warm append now uses one conditional `_log` `PUT`, not the historical two-write flush target. Local RustFS measurements in `CAS-487` report 25 to 14 requests and 22.2 to 11.6 ms median over 25 runs. The warm SQL oracle does not establish that every cold post-publish view avoids a read. `CAS-176.4` owns view seeding; `CAS-176.1` tracks the remount assertion. A checkpoint 412 fallback is no longer a warm append path.
- Historical record, as originally reported; current corrections are above:

On the otel.demo canary a part publish takes 389 ms: 249 ms of ref-lane wait and 125 ms in five serial S3 reads (audit F30).
The five reads are two catalog `GET`s, two `_ckpt` `GET`s and one manifest re-read; 748 ms of an 887 ms insert is lane queue wait.
A flush is four serial round trips: catalog `GET`, `_ckpt` `GET`, `_log` `PUT`, `_ckpt` `PUT`. The 108.7 `GET`/part insert figure includes these reads.
decision-5 (owner, 2026-09-25, audit F31): namespaces are node-owned (`<server_root_id>/store/<uuid>@cas@`), so each read re-checks a race this process already closes in-process, or re-fetches bytes it already holds.
Verified: the only `Live`-to-`Removing` catalog write is `CasRefCatalog::beginRemoving`, reachable from the node's own drop path or from `CasDecommission` after it claims the victim's lease (fails closed while live, `CasPool.cpp:754-769`).
Four subtasks, one per read. Target: a publish is blob PUTs, one manifest PUT, two `_log` PUTs and two `_ckpt` PUTs, no GET; a flush goes from four round trips to two. Nothing changes in what is written or when.
Expected effect on F30's numbers: 125 ms saved directly and about half of the 249 ms lane wait, roughly a 2x faster publish.
Out of scope: the blob `HEAD` (decision-1) and the lazy `_ckpt` question (audit F5, separate owner decision).

Provenance: BACKLOG/ref-protocol.md#part-publish-zero-gets, absorbing BACKLOG/performance.md [ckpt-read-policy], #ref-catalog-read-per-commit and #writepath-candidates-post-stage1 item (5). Verified 2026-09-26 against b1c34d03479 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6): all four reads present on both.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Verify the warm `INSERT` request counts on S3, including catalog, `_ckpt` and manifest `GET`s.
- [ ] #2 Verify a healthy warm ref-lane append uses one conditional `_log` `PUT`.
- [ ] #3 Record matched before and after publish latency and request counts on current HEAD.
- [ ] #4 Test the current ambiguity and remount paths, including the catalog-read assertion in `CAS-176.1`.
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
First recorded: 2026-08-03 (73755caa6e5, by 'ckpt-read-policy')

CAS-487 delivers part of this task: two of the four reads are gone (the `_ckpt` read and the `_ckpt` write); a flush is one `_log` `PUT`. The catalog `GET` stays until Part B. The manifest re-read (CAS-176.3) stays. AC #3 (matched before/after on HEAD) is still owed.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. PR 2831 delivers AC1 to AC3: a lone INSERT issues no catalog, `_ckpt` or manifest read, and an append is one `_log` PUT. AC4 needs one decision: the fallback reads it lists mostly no longer exist; close with that reason after CAS-176.1 AC3.

2026-11-17: Children after PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) : CAS-176.1 and CAS-176.3 landed, CAS-176.2 closed as obsolete, CAS-176.4 open.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Task notes: PR 2831 delivered AC1-AC3 (one `_log` PUT, no `_ckpt`, no manifest re-read on a lone INSERT); test `gtest_cas_ref_writer.cpp:2030` `PartPublishCostsTwoLogCreatesAndNoCatalogOrCkptRequest`. Left: AC4 (remount/ambiguity path with catalog-read assertion, = CAS-176.1 AC3); view GET after publish (CAS-176.4). Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task notes: PR 2831 (0aa837e942e, ancestor of the checked branch) delivers AC1-AC3; child CAS-176.4 is still open and AC4 (fallback-read gtests) awaits a decision. Changes: label needs:decision; depends on CAS-176.4. Would settle it: owner decision on AC4 (the listed fallback reads mostly no longer exist) and the outcome of CAS-176.4; the task cannot close while that child is open. Owner question: AC4 lists fallback reads (412 on _ckpt, Unresolved staging PUT) that mostly no longer exist after PR 2831: drop AC4 or keep it for the remaining ones?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the append target and failure paths changed, and the warm SQL oracle does not exercise every post-publish reader.
Size: L -> M (label updated). Estimate: 1–2 days excluding cache work.
Assessment: size L -> M, estimate 1–2 days (bucket 2-3d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Record the shipped 26.8 request cuts and make the remaining gates a current S3 measurement, the cache decision and a targeted supersession assertion.
Finding: Warm INSERT has a zero-read oracle. One log create replaced two writes, and post-publish view loading remains separate.
Remaining work: Update the budget to one successful log create per healthy warm append. Keep the CAS-176.1 remount assertion and the existing staging settlement tests as the failure gate. Compare matched pre-bundle and current S3-backed builds on separate pools, with a warm lone INSERT and the actual post-commit view consumer exercised separately. Capture exact keys and verbs, `NewPart` and query events, and separate queue wait from append service time.
Links: CAS-176.1 and CAS-176.4 remain. CAS-176.2 is obsolete on 26.8 and CAS-176.3 shipped. CAS-487/488 share the measurement and remount work respectively. CAS-113 gates throwable cache work on the transaction path. CAS-321 consumes the request evidence.
Owner questions: 1. Should the revised zero-GET criterion cover a warm lone INSERT only, or also the first view load on a part publishing workload such as the canary's? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-176
---
<!-- COMMENTS:END -->
