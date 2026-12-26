---
id: CAS-600
title: Guard every remaining unchecked optional dereference in CAS tests
status: Done
assignee: []
created_date: '2026-11-30 23:09'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:ci'
  - 'risk:low'
dependencies:
  - CAS-207
priority: low
ordinal: 705000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Guard 16 more unchecked optional dereferences in CAS gtests.

**Why.** CAS-207 added `requireValue` and `requireFound` and fixed the five confirmed sites. A scan found 16 more places where `EXPECT_TRUE(x.has_value())` or `EXPECT_NE(it, end)` precedes a dereference. Two already carry a ternary guard.

**Goal.** Read each site and switch it to the accessor or an `ASSERT_*` where it can abort. Check the remaining `EXPECT_TRUE(...has_value())` lines for a missing guard.

**Details.**
- Split from CAS-207 on 2026-12-01 (that task keeps: the accessor, and the five confirmed sites).
- The 16 sites are listed in the CAS-207 spec (`tmp/stab/batch-03/SPEC.md`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each of the 16 listed sites is read and uses `requireValue`, `requireFound` or an `ASSERT_*`, or has a guard already
- [ ] #2 Each remaining `EXPECT_TRUE(x.has_value())` in the CAS gtests is followed by a guard or has no dereference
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
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (6ab1e07a6520, dfcedd11af43). The listed sites have a guard. `gtest_cas_ref_writer.cpp` still has other unchecked dereferences of `lifeIfCatalogedForTest`. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
