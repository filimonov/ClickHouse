---
id: CAS-186
title: "Refresh the part-write release contract"
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'area:replication'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:spec'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'estimate:2-3d'
dependencies: []
references:
  - R/Pool/CasPartWriteTxn.h
  - R/Pool/CasPartWriteTxn.cpp
  - R/Parts/PartFolderAccess.cpp
priority: medium
type: design
ordinal: 243000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The release contract for prepared part writes needs to match the current cleanup path.

**Why.** Uncertain cleanup can transfer to the pool and settle after the transaction is destroyed.

**Goal.** Document ownership, proof and operator signals for every current exit.

**Details.**
- Correction: the July spec existed at commit `11fb837e17c` and was consolidated in `f5c01e88d01`; the old marker was replaced. `publication_attempted` tracks blob staging-envelope reuse, not a general promotion proof. Describe precommit ownership, promotion evidence, receiver action, cleanup ownership and final diagnostics. Cover pre-stage refusal, staging ambiguity, receiver unwind, no-send, rejection, sent ambiguity, durable unacknowledged, confirmed post-commit exception, cancellation and cleanup handoff. See `CAS-123`, `CAS-379` and `CAS-391`.
- Historical record, as originally reported; current corrections are above:

Three layers each own their own abort and retry; `isTerminal` is overloaded; nine proven-no-send exits are erased into a generic `NETWORK_ERROR`.
Settled-late releases log false ERROR/WARNING lines, and unproven releases have no exactly-once emission contract.
User-directed extraction (2026-07-29). Partial progress: the single-`attempted`-bit proof channel exists (`publication_attempted`, `R/Pool/CasPartWriteTxn.h:24-40`). No spec exists in `docs/superpowers/specs`.
Spec content: the single-bit proof channel, destructor-owned last-word emission, a severity ladder, and the marker-sync fix.

Provenance: BACKLOG/ref-protocol.md#ref-protocol-ledger [PART-WRITE-RELEASE-SEAM]. The source's gate 'before relink implementation touches this seam' has passed (forced relink on fetch merged 2026-09-04). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Refresh the consolidated spec with ownership, emission and severity rules.
- [ ] #2 List every current exit and its proof class.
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
First recorded: 2026-07-29 (a949f5d9e46, by 'PART-WRITE-RELEASE-SEAM')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: no spec in docs/superpowers/specs covers the seam (only a passing PreparedPartWrite mention in specs/2026-11-15-cas-append-without-catalog-read-design.md:220); publication_attempted still in Pool/CasPartWriteTxn.h. Changes: none. Pointers stale: R/Pool/CasPartWriteTxn.h:24-40 not rechecked; PR 2831 changed the publish path (no catalog/_ckpt reads), so the exit list must be re-derived.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the requested spec existed and was consolidated, and its release and marker premises have changed.
Size: L -> M (label updated). Estimate: 8–11 h spec.
Assessment: size L -> M, estimate 8–11 h (bucket 2-3d), complexity high, risk medium, certainty high.
Recommendation: rewrite the task: Recover the historical contract and refresh its exit and observability rules for the current lane and deferred cleanup.
Finding: July spec exists in history. Cleanup now hands off to the pool, and the old apply marker is gone.
Remaining work: Refresh the recovered spec with separate columns for precommit ownership, promotion evidence, receiver action, cleanup owner and final diagnostic. Cover pre-stage refusal, staging failure with possible grant, guard unwind after T2, closure refusal/no-op, backend no-send/definite reject, sent ambiguity, durable unacknowledged, confirmed plus post-commit exception, cancel and each cleanup settlement or handoff.
Links: CAS-123 shares the T2 receiver exits and can proceed independently. CAS-379 and CAS-391 share the old-build/current-lane promotion cut. No hard prerequisite for the spec. One documentation commit is feasible.
Owner questions: 1. Should the authoritative signal count unresolved handoffs at transaction destruction, or report only a duty the pool ultimately cannot settle, with handoffs tracked separately? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-186
---
<!-- COMMENTS:END -->
