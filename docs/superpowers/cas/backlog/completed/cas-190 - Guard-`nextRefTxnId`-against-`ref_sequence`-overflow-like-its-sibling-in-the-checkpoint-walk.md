---
id: CAS-190
title: >-
  Guard `nextRefTxnId` against `ref_sequence` overflow like its sibling in the
  checkpoint walk
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:ref-ledger'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
dependencies: []
references:
  - R/Pool/CasRefProtocol.cpp
priority: low
type: chore
ordinal: 247000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`nextRefTxnId` (`R/Pool/CasRefProtocol.cpp:589-594`) returns `ref_sequence + 1` unguarded.
The checkpoint-bounded walk throws `CORRUPTED_DATA` on the same step at `UINT64_MAX` (`:940`, `:947`).
Add the guard, or document at the function why the bound is unreachable. Same finding as 2031-triage cluster C-0514.

Provenance: BACKLOG/ref-protocol.md#ref-protocol-ledger [reftxnid-wraparound-guard-missing]. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `nextRefTxnId` at `ref_sequence == UINT64_MAX` throws `CORRUPTED_DATA` (gtest), or a comment proves it unreachable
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
First recorded: 2026-08-04 (967849c785b, by 'reftxnid-wraparound-guard-missing')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: obsolete (high). Evidence: nextRefTxnId no longer exists (grep empty); its successors in Pool/CasRefProtocol.cpp:89-92 and :151-154 throw CORRUPTED_DATA at ref_sequence == UINT64_MAX before + 1. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: obsolete -> rewrite (high), CHANGED: the replacement is guarded and test-covered on 26.8, but 26.6 still has the original unchecked increment.
Size: XS -> S (label updated). Estimate: 2–4 h + CI.
Assessment: size XS -> S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Make this a 26.6-only boundary hardening item, with the neighboring writer-recovery probe called out separately.
Finding: The 26.8 replacement guards and tests the max sequence. 26.6 still wraps in the allocator and a recovery probe.
Remaining work: On 26.6, check max before same-epoch addition and raise `CORRUPTED_DATA` with the epoch and sequence. Preserve the existing other-epoch result, on-store format and failure propagation. Add a direct boundary case to `gtest_cas_ref_contiguous_alloc.cpp` beside the ordinary and fresh-epoch checks at `:287–299`. Assert exact max refusal, max-minus-one increment and fresh-epoch reset.
Links: The task already incorporates 2031 cluster C-0514. No prerequisite or unblock. A narrowly scoped allocator guard is a 26.6 stabilization candidate.
Owner questions: 1. Should this remain open for 26.6 hardening, or close with the covered 26.8 replacement?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-190
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure).
Workaround: None needed.
Consequences: The ref sequence wraps at 2^64 in one epoch.
Exposure: Unreachable in ordinary traffic; only malformed metadata.
Fix: 2-4 h guard, not written.
Effect on this task: This task is 26.6-only hardening with no remaining scope: candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
