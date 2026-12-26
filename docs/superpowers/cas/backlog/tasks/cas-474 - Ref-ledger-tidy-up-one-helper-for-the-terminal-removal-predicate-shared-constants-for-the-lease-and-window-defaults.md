---
id: CAS-474
title: Reuse ref-ledger predicates and share matching defaults
status: Done
assignee: []
created_date: '2026-11-13 03:02'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: chore
ordinal: 579000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reuse the terminal-removal predicate and share defaults that have the same meaning. Preserve behavior.

**Why.** Duplicate expressions and literals make internal maintenance harder.

**Goal.** Reduce duplication without changing effective configuration or wire bytes.

**Details.**
- `isTerminal` already implements the predicate. The disk lease default is now 40 s, not 120 s. The direct pool default is 30 s; the request window default is 120 s.
- The predicate `lifecycle is not Live and remove_txn_id is set` has seven raw uses in `CasRefLedger.cpp`, despite the existing helper. The defaults of the mount lease and the request window are independent literals in the settings table, PoolConfig and tests; the gtest fixtures run on a 30 s lease while the former shipped default was 120 s. Default-pinning tests mirror the implementation. Pure refactor, no behaviour. Source: whole-branch review of wave 1 of PR https://github.com/Altinity/ClickHouse/pull/2831, tmp/prbundle/wave1/final/umbrella-aggregate.md (U-19, U-21, U-25).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Split off: the seven raw uses of the terminal-removal predicate in CasRefLedger.cpp are replaced by RefTableState::isTerminal in the task "Use RefTableState::isTerminal at the seven sites that spell it out". Left here: the shared defaults of the mount lease TTL (disk setting 40 s against 30 s in PoolConfig and CasMountRuntime), the request window, the matching renewal cadence and the direct-pool TTL cleanup. New task: CAS-615.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (d9cafd947f80). The mount and request defaults are defined once; no value changed. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: Pool/CasRefProtocol.h:282 isTerminal() already is the terminal-removal predicate; CasRefLedger.cpp uses it twice and has one remaining raw lifecycle compare. Changes: size unset -> small (S): small refactor; risk set to low; confidence set to plausible; type unset -> chore: pure refactor. Size: S. Pointers stale: 'predicate written seven times in CasRefLedger.cpp' no longer matches: a helper exists. Would settle it: whether the shared constants for lease and window defaults still need doing (not checked).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged: reuse the existing helper, update the lease premise to 40 s, and retain the seven still-duplicated call sites.
Size: S (unchanged). Estimate: 4–6 h + gates.
Assessment: size S, estimate 4–6 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Make mechanical predicate substitutions and share only defaults with matching semantics.
Finding: Seven raw checks remain despite isTerminal. Share the 120 s window constant and keep disk/direct leases at 40/30 s.
Remaining work: Replace the seven exact expressions with `isTerminal` under their current locks and keep the follow-up reads, stale-life checks and their error propagation. Use `kDefaultRequestWindowMs` in the settings declaration. Share the 10-s cadence and the 30-s direct TTL between the relevant config types while keeping the 40-s disk TTL explicit and separately named. Preserve effective configuration and wire bytes.
Links: No prerequisite or unblock. CAS-297 owns deployment default evidence, and CAS-480 records the 120-to-40 s TTL decision. The two cleanup parts can be independent commits in a stabilization PR. No 26.6 port is needed for the 26.8 cleanup.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-474
---
<!-- COMMENTS:END -->
