---
id: CAS-240
title: Update the token contract to match current request behavior
status: Done
assignee: []
created_date: '2026-09-04'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'area:backend'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - docs/superpowers/specs/2026-09-02-cas-backend-token-contract-design.md
  - docs/superpowers/cas/2026-09-03-request-contract-rulings.md
documentation:
  - docs/superpowers/specs/2026-09-02-cas-backend-token-contract-design.md
priority: low
type: docs
ordinal: 305000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reconcile the token-contract spec with the current implementation.

**Why.** Its request and credential rules have drifted from the code.

**Goal.** Describe the current publication, refresh, ref-lane and catalog behavior by protocol generation.

**Details.**

- `docs/superpowers/specs/2026-09-02-cas-backend-token-contract-design.md` is at revision 13 and disagrees with the code in three places:
- `:711` `ensureBlobPresent` row: prescribes `op.publish(…, Retry::once())` and "never the shared `standard`"; the former frozen-policy deadline description is stale. The code again uses `Retry::once()` per publication, with at most 8 publications and separate request windows.
- `:514`, `:521`, `:771` name `isAccessTokenExpiredError` as the refresh predicate; CAS uses the narrower `isRefreshableCredentialError`
  (named codes only, never `S3Errors::UNKNOWN`), while the S3 buffer retains its broader predicate. This was ruled in `docs/superpowers/cas/2026-09-03-request-contract-rulings.md`.
- `:716` ref-lane row says `create` under `standard` for `commitRefChunk`, the recovery walk and `resolveWedgeOnce`; the code and the
  coverage-gate paragraph use `once` for the wedge retry and the epoch seal (the lane's next flush is the retry).
CAS-81 corrects another sentence of the same spec; do both in one revision.

- Provenance: BACKLOG/docs-and-cleanup.md#minor (spec drift ensureBlobPresent, spec drift isAccessTokenExpiredError) and #spec-drift-ref-lane-once (external test review tests-02 #7/#8). Related CAS-81. Verified 2026-09-26 against 6eb16e1cc56.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Revision 14 states the landed policy and 8-publication cap for `ensureBlobPresent`, names `isRefreshableCredentialError` with its reason, and splits the ref-lane row into `standard` and `once`
- [x] #2 No sentence of the spec contradicts the code on these three points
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
First recorded: 2026-09-04 (f51cf398a1f, by 'spec-drift-ref-lane-once')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 changes the first drift: `CasOperation::freeze` and `Retry::asSingleAttempt` are removed, and `PartWriteTxn::ensureBlobPresent` publishes with `Retry::once()` per publication, capped at 8 publications. The spec's `:711` row (`op.publish(…, Retry::once())`) may now match the code; check it against the 8-publication cap before revising. The other two drifts are unchanged.

2026-12-01, stabilization: not taken as a small fix. The document lives under docs/superpowers, which the code branch does not track: do it on cas-gc-rebuild together with CAS-81. Evidence: tmp/stab/batch-01/DOSSIER-D.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: spec still at Revision 13 (line 12) and names isAccessTokenExpiredError at :514, :521, :771. Changes: none. Pointers stale: ensureBlobPresent :711 and ref-lane :716 rows not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: The broad predicate still exists in the S3 transport, and the publication row describes the older marker protocol.
Size: S (unchanged). Estimate: 3–3.5 h.
Assessment: size S, estimate 3–3.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Specify the credential rule at each layer and state which protocol generation each inventory row describes.
Finding: CAS uses the narrow predicate; S3 still uses the broad one. The publication inventory also mixes marker and intent generations.
Remaining work: Revise the intro, inventory and coverage references together. Describe the frozen policy and cap, separate current intent lookup from older release behavior, and retain `HEAD` before publish and the fresh-envelope obligation. Rewrite CAS classification and credential outcome prose at :513–534, preserving the S3 buffer predicate in :762–795 and clarifying who can refresh or reissue.
Links: Same revision as CAS-81; no implementation prerequisite. Overlaps CAS-405.6's request-window guidance and CAS-76's classification discussion. Suitable for one docs stabilization commit after the card is corrected.
Owner questions: 1. Which revision-14 baseline should the inventory describe, the intent branch with a labeled release delta, or released 26.8 with a separate intent update? Prefer the intent baseline for this study.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-240
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, Revision 14 of the token contract spec matches the code at 65159a3eefb0 on the three points, after three review rounds.
<!-- SECTION:FINAL_SUMMARY:END -->
