---
id: CAS-351
title: "Fence a mount when recovery finds a successor epoch"
status: To Do
assignee: []
created_date: '2026-10-08 16:49'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
priority: medium
type: bug
ordinal: 445000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A deposed mount can discover a successor during recovery without immediately fencing itself.

**Example.** A later append can report a permanent seal rejection instead of initiating remount.

**Goal.** Latch and report proven successor evidence during recovery for writing mounts.

**Details.**
- Current code prevents the described post-seal append. The old 26.6 scenario below is historical.
- Historically, `runRecoveryWalkOnce` could replay a successor's seal of this mount's live epoch (or records above it) and install a Ready lane without a latch. Path (i) then hits the deposed-lane gate without a latch; path (ii) writes one object past the seal and fails a round later in `checkRefCkptInvariants`. Fix exists as commit 1556359b7ac on branch `fix/antalya-26.6/cas-ref-lane-recovery-seal-fault` (stacked on PR 10 v2): latch, report and `CORRUPTED_DATA` when the final seal's epoch is >= live or the last applied epoch is > live, scoped to writing mounts (`live_epoch != 0`). Still owed: a test for the "records above the live epoch without a seal" condition alone, three comment fixes, a wider title. Opens after PR 10 v2 merges.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The two paths latch and request the remount before any error
- [ ] #2 A read-only mount is never faulted
- [ ] #3 Each condition has its own red-first test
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
2026-10-12 noclock audit (docs/superpowers/cas/2026-10-12-late-request-audit/objects/reflog.md R10–R12): recovery reading a successor's history is harmless by itself (R10; codex agrees, U12 dropped). The harmful branch is R11: a mount whose own epoch is already sealed by a higher mount derives `(E,k+1)` above its seal; `checkRefCkptInvariants` refuses, the table wedges with a false `CORRUPTED_DATA`. Writer gate: reject when `last_epoch_seal.writer_epoch >= live_epoch` (~15 lines). Trigger (a) is the lower-epoch reclaim (CAS-178).

2026-10-19: ported together with PR 10 v2 to fix/antalya-26.6/cas-ref-lane-fault-latch-2 @d0480a861845 (base 8fefc27bd625, 4 commits); release CAS* per commit, ASan 2686. Model on local branch models/reflane-fault-latch-port (NoRecoveryOverSuccessor, run_reflane.sh 34/34), not yet on cas-gc-rebuild. Body tmp/lease-series/port/pr10/pr-body.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: fix commit 1556359b7ac is not in the checked branch (merge-base --is-ancestor: no); recovery in Pool/CasRefLedger.cpp:1190-1215 adjudicates retained attempts but no latch/CORRUPTED_DATA for a successor seal >= live epoch was found. Changes: none. Would settle it: whether the lazy-tombstone rework (4a06eabac6c) already covers the successor-seal case in runRecoveryWalkOnce.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: 26.8 already prevents the post-seal append, while automatic mount fencing and remount remain open.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Port the latch-first recovery reaction to the current chain and scope the legacy post-seal write fix to 26.6.
Finding: 26.8 already closes later chains before append. It still does not latch or request remount on recovery evidence.
Remaining work: Adapt the local final port's recovery guard to the exact checkpoint and linked replay. For an owned namespace on the admitted nonzero writer epoch, use `getOpenTransition().seal_id` for a final seal at or above live and `getGreatestApplied` for a record or validated snapshot above live.
Links: CAS-178 and CAS-364 shipped the mount epoch prerequisites. PR 10 v2's local latch/report-order commits supply the relevant implementation.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-351
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, understood and safe fix).
Workaround: None needed.
Consequences: Recovery that sees a successor's takeover does not latch the mount at once; no data effect established.
Exposure: A deposed mount recovering a namespace.
Fix: 1.5-2.5 days; the 26.6 legacy guard is not written.
Effect on this task: The 26.6 legacy fix is dropped; the current-chain port continues for 26.8.
---
<!-- COMMENTS:END -->
