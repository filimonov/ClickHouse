---
id: CAS-453
title: Show both writer epochs when a creator fence cannot be proven dead
status: Done
assignee: []
created_date: '2026-11-11 16:16'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:late-request-audit'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: enhancement
ordinal: 557000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A creator-fence refusal omits the mount slot epoch. An operator cannot distinguish a regressed slot from a live creator from the message.

**Example.** The slot epoch is below the creator fence epoch. Reconcile refuses with a retry-later message but does not show the two values.

**Goal.** Include both epochs in the refusal and test the message.

**Details.**
- `isCreatorFenceTerminal` (`CA/Pool/CasServerRoot.cpp`) answers false for a mount slot whose writer epoch is below the fence epoch. `reconcileStaleCreator` and `cancelStalledCreating` then refuse until the server root restarts, GC fences the slot, or decommission writes a farewell. The refusal text does not name the slot epoch, so an operator cannot tell a regressed slot from a live creator. Unreachable in normal operation: the slot epoch is monotone and the fence is minted after the claim lands. Reachable only after operator deletion of the slot and epoch objects. Provenance: CAS-364 review, tmp/noclock/drafts/prep/364/REVIEW.md (needs verification, sources 1, 12).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The refusal of a reconcile or cancel names the slot's writer epoch and the fence epoch (gtest on the message)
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
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 3999074b07b0 ("Name the slot epoch when a creator fence is not proven dead"); not pushed yet. Spec and reviews: tmp/stab/batch-01/.

The base already has all 98 added lines of the source commit. Source commit `00d05f319244` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: isCreatorFenceTerminal still exists (Pool/CasServerRoot.h:582); refusal text not re-read. Changes: impact:operability; label quick-win; type bug -> enhancement: unreachable-in-normal-operation diagnosability gap, not wrong behaviour. Would settle it: the current refusal text of reconcileStaleCreator / cancelStalledCreating (does it name the slot epoch).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–6 h.
Assessment: size S, estimate 4–6 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Preserve the slot epoch from the existing probe and include it in both foreground retry messages.
Finding: Both retries discard the observed slot epoch. Report both epochs from the deciding GET and keep the refusal.
Remaining work: Keep the single exact `GET` in `CasServerRoot.cpp`. Expose its observation as status plus optional decoded slot epoch, preserving a status-only wrapper for GC and fsck, and capture that observation from the existing catalog callback for the two `CasRefLedger.cpp` retry branches. Share the formatting of creator root, fence epoch and slot epoch; clearly spell out absent or undecodable slots.
Links: CAS-364 supplied the strict epoch classifier on 26.8. CAS-511 overlaps at the creator-slot probe and background diagnostics, but can keep its current policy. No implementation dependency or blocked task.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-453
---
<!-- COMMENTS:END -->
