---
id: CAS-92
title: Clarify the internal GC frontier probe budget
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-30 21:46'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'risk:low'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-7
dependencies: []
references:
  - CA/Pool/CasPool.h
  - CA/ContentAddressedSettings.cpp
documentation:
  - docs/en/antalya/cas/configuration.md
priority: low
type: enhancement
ordinal: 127000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Review how the internal frontier probe budget represents an unlimited budget.

**Why.** A zero budget suppresses GC destruction, unlike other budget conventions.

**Goal.** Decide whether this test-only seam needs a clearer contract.

**Details.**
- Every other GC budget reads `0` as unbounded; `gc_frontier_probe_budget` reads `0` as "probe nothing", and one unprobed
namespace suppresses all destruction for the round.
  The default is spelled `std::numeric_limits<uint64_t>::max()`
(`CA/Pool/CasPool.h:155`) because tests drive the exhaustion path with `0`. If exposed as a disk setting, `0` would stop GC deletes permanently.
  A finite value that fits ten namespaces would stop GC in a larger pool.
  No disk configuration mapping was found in the current code.
Spec C2 leaves this budget out of scope. Revisit after B1, which replaces the frontier probes' role in discovery.

- Provenance: BACKLOG/gc.md#gc-round-budgets-not-backpressure class E. Verified 2026-09-26 against 59494ebf366.

- Update 2026-11-21: The knob appears in PoolConfig (Pool/CasPool.h:156) and tests only; it is not in ContentAddressedSettings.cpp or configuration.md. If no user config path exists, the operator-footgun story does not hold and the task shrinks to a naming cleanup (or closes); confirm how, if at all, a disk config reaches PoolConfig::gc_frontier_probe_budget before acting.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decide and document the internal budget’s unbounded value; preserve a way to test exhaustion.
- [ ] #2 If exposed as a disk setting, warn when its configured value suppresses deletes.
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

Identifier trace: the earliest docs mention of `std::numeric_limits<uint64_t>::max()` is 2026-08-04 (6cbeec21537); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01: closed, already done. The unbounded default is documented at CA/Pool/CasPool.h:150-158 and docs/en/antalya/cas/architecture/garbage-collection.md:1120-1122 (internal PoolConfig field with no disk setting); the exhaustion test exists (src/Disks/tests/gtest_cas_gc_frontier_gate.cpp:515); the field is not exposed as a setting, so the warning criterion does not apply. Checked at 8369d42aab3f (tmp/stab/batch-01/DOSSIER-E.md).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: grep frontier_probe_budget in cas-pr1 src and docs/en: only Pool/CasPool.h:156 (PoolConfig default max()), Gc/CasGc.cpp, gtest_cas_gc_frontier_gate.cpp and architecture/garbage-collection.md; not in ContentAddressedSettings.cpp and not in configuration.md, so no operator-reachable setting parses it. Changes: description: Update paragraph appended. Pointers stale: CasPool.h:155 now :156; 'setting' and ContentAddressedSettings.cpp reference look wrong. Would settle it: whether the disk config reaches PoolConfig by another path (e.g. generic key-to-field mapping) not found by name.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> obsolete (high), CHANGED: verified that disk XML cannot set the internal field on either release line or intent HEAD.
Size: S -> XS (label updated). Estimate: 20–30 min.
Assessment: size S -> XS, estimate 20–30 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: Keep the internal exhaustion seam and handle any future probe-cost change with CAS-29.1. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: No disk XML path on either line. The internal exhaustion seam warns and still has a real delete-suppression test.
Remaining work: Close without changing the field or the gate. The existing `AnExhaustedProbeBudgetSuppressesEveryDeleteFamily` removes the checkpoint and checks the actual deficit plus delete counters (`src/Disks/tests/gtest_cas_gc_frontier_gate.cpp:1023–1068`). If a later inventory change removes this seam, retain equivalent negative coverage for known lives with missing proofs.
Links: CAS-128 explicitly excludes this field. CAS-29.1 owns removing the global hint LIST from discovery and may change the cost or usefulness of this seam. No prerequisite or unblock for closure. No stabilization code commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-92
---
<!-- COMMENTS:END -->
