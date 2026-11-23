---
id: CAS-205
title: >-
  Move `creatorFence`, `fixedTerminality` and `findEntryForTest` into
  `cas_test_helpers.h`
status: Done
assignee: []
created_date: '2026-07-31'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-4
dependencies: []
references:
  - src/Disks/tests/cas_test_helpers.h
  - src/Disks/tests/gtest_cas_ns_creation_lifecycle.cpp
  - src/Disks/tests/gtest_cas_ref_ckpt_join.cpp
priority: low
type: chore
ordinal: 262000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The three helpers are duplicated verbatim in `T/gtest_cas_ns_creation_lifecycle.cpp:33,41,46` and `T/gtest_cas_ref_ckpt_join.cpp:136,143,148`,
and both files already include `cas_test_helpers.h`. A fix to one copy silently misses the other.
The broader question of what belongs in the shared header was deferred as a convention question; this task settles only these three.

Provenance: BACKLOG/testing-and-ci.md#test-helper-third-copy; verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each helper has one definition, in `cas_test_helpers.h`
- [ ] #2 `CAS*` gate green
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
First recorded: 2026-07-31 (a577bfffcc6, by 'test-helper-third-copy')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: cas-pr1 src/Disks/tests: creatorFence, fixedTerminality and findEntryForTest are defined only in gtest_cas_ns_creation_lifecycle.cpp:33,41,46 and not referenced in gtest_cas_ref_ckpt_join.cpp or any header, so the duplication the task names is gone.. Changes: none. Pointers stale: gtest_cas_ref_ckpt_join.cpp:136,143,148 no longer hold these helpers.. Would settle it: Owner may still want the single copy moved into cas_test_helpers.h; that is not required by the stated problem..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: obsolete -> rewrite (high), CHANGED: three duplicates were removed with the frontier tests on 26.8, but both copies still serve live tests on 26.6.
Size: XS -> S (label updated). Estimate: 1–2 h + CI.
Assessment: size XS -> S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Retain the deduplication only as a 26.6 test maintenance item.
Finding: 26.8 removed the only duplicate caller; 26.6 still uses the three copied helpers in both suites.
Remaining work: Keep the current file-local scope on 26.8. If implementing on 26.6, move just the three bodies into `src/Disks/tests/cas_test_helpers.h` as inline `DB::Cas::tests` functions and qualify or import them at both existing consumers. Preserve fence-generation default 1, the explicit true/false stub and the lookup's borrowed lifetime. Keep the catalog snapshot bound to a local variable. No new test is needed.
Links: No prerequisite, unblock or same-fix task identified. CAS-294.3 concerns production test accessors and is separate. This could be a small 26.6 stabilization commit if that line still takes test cleanup.
Owner questions: 1. Should 26.6 take the fixture extraction, or should this close with the deletion of the duplicate on 26.8?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-205
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Duplicated test fixtures.
Exposure: Maintainers.
Fix: 1-2 h.
Effect on this task: This task is 26.6-only test maintenance with no remaining scope: candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
