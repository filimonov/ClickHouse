---
id: CAS-29.7
title: Measure why reference cleanup refuses deletes
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-1
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - >-
    docs/superpowers/reports/2026-09-15-cas-gc-dead-namespace-debris-cleanup-codex-reviews/review_r2.md
documentation:
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#b3-cleanup-licence
parent_task_id: CAS-29
priority: high
type: spike
ordinal: 113000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure why reference cleanup refused deletion under the old whole-catalog check.

**Why.** Unrelated table changes could prevent cleanup and let old objects accumulate.

**Goal.** Determine whether a per-namespace licence is justified. The code now uses that licence, so the old refusal measurement is obsolete.

**Details.**
- This is the historical investigation. The catalog etag no longer decides whether cleanup deletes a chunk.
- Before its first chunk `cleanupRefObjects` requires `current_catalog.etag == folded.catalog_cut->etag`, equality of the whole
pool catalog with the fold's cut (`CA/Gc/CasGc.cpp:3586-3597`, `authorityHolds`), and one refusal stops the whole pass (`:3690`).
Any CREATE or DROP of another table between fold and cleanup changes the etag. Run 8 of the msan rig: of 85
`ref_object_cleanup` rows, 37 read nothing (no checkpoint), 40 built a chunk and were refused at the catalog comparison,
8 deleted something (7 at the 5,000 cap). The loop: longer round, more aborts, more listed keys, longer round.
Step 0: from run 8's Phase rows, the window between the fold's cut and cleanup against the lane's CREATE/DROP rate.
Step 1: ProfileEvents per stop reason (etag only with row and life unchanged / row or life changed / `gc/state` absent or
moved) plus planned-but-undeleted objects per round; one 60-90 min local ca-s3 stateless run in a release build.
Relaxing the etag comparison is not allowed at this step.

- Provenance: BACKLOG/gc.md#covered-log-cleanup-aborts-on-catalog-etag plan steps 0-1. Verified 2026-09-26 against 59494ebf366 and 0dbbd797792 (etag comparison identical).

- Update 2026-11-21: Counters (AC #1) are delivered by 28e4e4956a6 in the branch. Remaining scope: the written share of refusals with row and life unchanged (AC #2) and the step-2 justification statement (AC #3); the 2026-11-11 note already states etag-only refusals dominate and CAS-29.8 is justified.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Three stop-reason ProfileEvents and a planned-not-deleted counter exist and appear on the `ref_object_cleanup` phase row
- [ ] #2 A written result gives the share of refusals whose row and life were unchanged, and the undeleted volume per run
- [ ] #3 The result states whether step 2 (licence adjudication) is justified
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
2026-11-30 review: closed, the whole-catalog refusal premise is gone; `Gc/CasGc.cpp:4902-4910` uses the per-life licence and compares the etag only for a counter.

First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `cleanupRefObjects` is 2026-07-12 (d372bf410d4); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-11 (CAS-447): CI evidence without the step-1 counters: on PR 2794 shard 2/2 CASRefCleanupObjectsDeleted stayed 0 for 3 h while CASRefCheckpointPublished ran ~20k/20 min; the local cas-s3 lane log has 46 'catalog observation/life moved' stops and no other stop reason in 30 min; the lane writes the catalog 2.3-3.5 times/s. Etag-only refusals dominate; step 2 (CAS-29.8) is justified by this data.

2026-11-11 spec: docs/superpowers/specs/2026-11-11-cas-ref-cleanup-per-life-licence-design.md (draft, not approved by the owner). Model: docs/superpowers/models/CaRefCleanupLicenceCore.tla, results in CaRefCleanupLicenceCore_RESULTS.md (12 configurations, all expectations met, TLC -workers 1). No existing model changes. Owner decisions 2026-11-11: implementation starts after PR 2805 merges into antalya-26.8 and is not part of it; no backport to antalya-26.6; the TLA+ model is added. Spec review (codex, 3 rounds): round 3 ended with 1 MAJOR, the incarnation-freshness premise is not guaranteed across admission retries of createNamespace. Folded into the spec as a stated gap and tracked as CAS-449, which is delivery step 0 and a prerequisite of the licence change. The corrected text has not had a fresh review round.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Counters delivered in PR 2831 by `28e4e4956a6`. The measurement reports are in `docs/superpowers/reports/2026-11-11-cas-pr1-ref-cleanup-bundle-measurements.md`. Open: the share of unchanged-row refusals.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: 28e4e4956a6 is in the branch; ProfileEvents CASRefCleanupStoppedLeaseMoved / StoppedAuthorityUnverified exist (Common/ProfileEvents.cpp:874-875); task note 2026-11-17 says counters delivered, open part is the share of unchanged-row refusals. Changes: description: Update paragraph appended. Would settle it: whether the written measurement result (AC #2/#3) exists in docs/superpowers/reports/2026-11-11-cas-pr1-ref-cleanup-bundle-measurements.md; the 2026-11-11 note already says step 2 (CAS-29.8) is justi….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 1–2 h + shared lane.
Assessment: size S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the shipped counters and completed adjudication, and use the archived release-lane measurements as the replacement for the unavailable historical refusal share.
Finding: Two archived lanes show deletion under ETag churn with zero pass stops. The old compound log cannot establish the refusal share.
Remaining work: Update the task to record the shipped observability and archived results. Define the run difference as planned entries minus completed chunk entries across observed phases. Keys can recur, failed chunks may already have deleted some keys, and a stop can leave later lives unplanned. Retain the requested ASan shard 2/2 and per-life end count as shared CAS-447 verification.
Links: CAS-29 parent. The original experiment fed CAS-29.8, now delivered with CAS-449/CAS-368. Share lane evidence with CAS-447. CAS-463 remains a separate reason a round may never reach cleanup. No stabilization code commit.
Owner questions: 1. Can the original historical refusal share be retired in favor of shipped counter evidence, or is a pinned legacy rerun required? Prefer retaining the evidence and retiring the historical requirement.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-29.7
---
<!-- COMMENTS:END -->
