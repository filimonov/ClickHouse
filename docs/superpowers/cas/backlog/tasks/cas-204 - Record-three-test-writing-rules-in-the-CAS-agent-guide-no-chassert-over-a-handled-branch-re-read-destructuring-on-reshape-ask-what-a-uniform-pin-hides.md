---
id: CAS-204
title: Add three test-writing rules to the CAS agent guide
status: Done
assignee: []
created_date: '2026-07-30'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'area:testing'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-4
dependencies: []
references:
  - docs/superpowers/cas/AGENTS.md
priority: low
type: docs
ordinal: 261000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Record three test-writing rules in the CAS agent guide.

**Why.** The rules preserve lessons from earlier code and test fixes.

**Goal.** Make the rules and their examples easy for future contributors to find.

**Details.**

- Three standing rules live only in the backlog file being retired; `docs/superpowers/cas/AGENTS.md` has none of them.
1. A reachable state that the code below handles must not also be `chassert`ed: picking both makes a branch exist in only half the builds
   (originating fix `16cb681aadf`, pinned by `CASAnomalyPolicy.NonReadyAtNewIdAllocationFaultsAndFailsClosed`).
2. When a function's return shape changes, grep every `auto & [` / `auto [` call site and read it; a shape-compatible reshape can silently rebind without a compiler error.
3. After a uniform pin (a fixture that forces every case to one state, for example the uniform catalog-admission pin), ask what the pin makes unconstructible; that case needs its own
   test built through the real path; the named test does not itself assert deferral (example: `CASGCShardIncarnation.UncatalogedStreamLifeDefersWithoutInventingNamespace`).

- Provenance: BACKLOG/testing-and-ci.md#rule-no-chassert-over-handled-branch, #rule-structured-binding-silent-rebind, #uniform-pin-removed-testability (rule); verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 `AGENTS.md` §5 or §3 states each rule in one line with its example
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
First recorded: 2026-07-30 (ef195461a7a, by 'rule-no-chassert-over-handled-branch')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -i chassert docs/superpowers/cas/AGENTS.md returns nothing. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 35–50 min.
Assessment: size XS, estimate 35–50 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: schedule: Add the three rules with current examples in the next CAS guide edit on master.
Finding: All three rules are absent. Use the fixture and real GC accurately: the uncataloged-life test does not assert deferral.
Remaining work: Add three one-line entries in §3, naming `CASAnomalyPolicy.NonReadyAtNewIdAllocationFaultsAndFailsClosed`, `CASGCShardIncarnation.DiscoveryEqualsPresentShards`, and `CASGCShardIncarnation.UncatalogedStreamLifeDefersWithoutInventingNamespace`. Say a shape-compatible change *can* silently rebind and inspect every destructuring call site, including qualified bindings.
Links: No dependencies or unblockers. Complements CAS-195's separation of debug-only verification from real admission behavior. Fits a master docs commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-204
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `AGENTS.md` section 3 has the three rules, each with a test as example.
<!-- SECTION:FINAL_SUMMARY:END -->
