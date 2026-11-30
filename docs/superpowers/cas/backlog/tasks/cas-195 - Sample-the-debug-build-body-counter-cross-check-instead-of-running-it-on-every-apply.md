---
id: CAS-195
title: Reduce debug-build ref counter checks during replay
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 21:45'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - R/Pool/CasRefProtocol.cpp
priority: low
type: chore
ordinal: 252000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reduce the cost of replay in debug and sanitizer builds.

**Why.** Each transaction recomputes all body counters, even during a long replay.

**Goal.** Keep the assertion and sample it during replay; retain full checks on previews.

**Details.**
- `RefTableState::debugAssertBodyCounters` recomputes body totals and `owned_manifests` from scratch on every `applyTxnInPlace` (`R/Pool/CasRefProtocol.cpp:585`) and every `admits` preview (`:730`) under `DEBUG_OR_SANITIZER_BUILD`.
- That turns the in-place apply's O(K+N) back into O(K*N) in exactly the builds soak and correctness runs use. Release builds are unaffected.
- Sample it: every `admits` preview, and `applyTxnInPlace` only on the first apply after an install or under a test-only flag. Do not delete the assert.
- Provenance: BACKLOG/ref-protocol.md#debug-body-counter-assert-on-replay (2031-triage CAS-054). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A K-transaction replay in a debug build no longer runs the full cross-check per transaction; a test-only flag re-enables it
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
First recorded: 2026-08-21 (6e464e597ed, by 'debug-body-counter-assert-on-replay')

2026-12-01, stabilization: not taken as a small fix. Needs a cost measurement and a design for the test-only switch. Evidence: tmp/stab/batch-01/DOSSIER-E.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefProtocol.cpp:629 (applyTxnInPlace) and :767 (admits preview) still call debugAssertBodyCounters unconditionally (defined :556). Changes: none. Pointers stale: CasRefProtocol.cpp:585 now :629, :730 now :767.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Move redundant debug cross-checks to replay and append-candidate boundaries and retain a test mode for every apply.
Finding: Both replay paths scan every successful record in debug and sanitizers. Retain admission scans and sample replay boundaries.
Remaining work: Keep `debugAssertBodyCounters` and run it for every `admits`. Give both replay entry points deterministic boundary checks, preferably first successful record after the base is loaded and once before a multi-record candidate is returned. A finish check still catches drift after the sampled first transaction. Use replay-local bookkeeping and a scoped test-only exhaustive policy with no production setting.
Links: No prerequisite. CAS-78 owns writer preview costs that survive this change, CAS-192 isolates the precommit-copy cost, and CAS-191 shares the replay base boundary. This can land independently in stabilization.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-195
---
<!-- COMMENTS:END -->
