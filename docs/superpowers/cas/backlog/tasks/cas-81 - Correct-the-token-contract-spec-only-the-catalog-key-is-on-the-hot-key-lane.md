---
id: CAS-81
title: Correct which shared key uses the hot-key lane
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'area:ref-ledger'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - docs/superpowers/specs/2026-09-02-cas-backend-token-contract-design.md
priority: low
type: docs
ordinal: 106000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Correct the backend token-contract spec about shared keys.

**Why.** It overstates which writes use the queue that serializes catalog updates.

**Goal.** Describe the catalog lane and its exceptions accurately.

**Details.**

- `docs/superpowers/specs/2026-09-02-cas-backend-token-contract-design.md`, `readModifyWrite` section, says a key several writers of one pool share "is written through the hot-key lane ... and never conflicts with itself". Its own site table puts only `CasRefCatalog::casUpdateImpl` on the lane; `PoolMeta::admitOrValidate`, `publishCkpt`, `allocateWriterEpoch`, `computeHeartbeatFloor` and `Gc::acquireOrRenewLease` are read-modify-write sites on shared keys that stay on the raw engine. Scope the claim to catalog submissions on one lane instance; completed-removal erasure bypasses it. State the claim for the catalog key only (hot-key lane task-1 review, item 4, 2026-09-04).

- Provenance: tmp/task-1-review.md item 4 (hot-key lane task 1 review, diff e59fe7e8e4b..c22ae7b9c9b); the deferred docs pass is closed.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The spec sentence names the catalog key as the only lane-covered shared key and lists the five raw-engine sites
- [x] #2 No other sentence in the spec implies lane coverage of all shared keys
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `allocateWriterEpoch` is 2026-07-01 (51160686f4f); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01, stabilization: not taken as a small fix. Same file as CAS-240, under docs/superpowers: do it on cas-gc-rebuild. Evidence: tmp/stab/batch-01/DOSSIER-D.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: spec 2026-09-02-cas-backend-token-contract-design.md:634-635 still says 'A key several writers of one pool share is written through the hot-key lane ... never conflicts with itself'. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 0.75 h.
Assessment: size XS, estimate 0.75 h (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct the sentence and the contradicting catalog example in the token-contract spec.
Finding: The spec overclaims and its example contradicts the table. Only catalog updates queue, and GC erase can still race them.
Remaining work: Name the ref catalog as the sole lane key and scope serialization to submissions on that instance of the lane. List the five requested raw sites, with the current checkpoint name alongside the historic spelling, and note the explicit completed-removal bypass. Align the before/after example and the inventory, then reread the full spec's lane references for universal claims.
Links: No prerequisite. CAS-321.3 would move completed erasure into the lane and should then revise that exception. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-81
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, Revision 14 of the token contract spec names the catalog key as the only shared key on the hot-key lane.
<!-- SECTION:FINAL_SUMMARY:END -->
