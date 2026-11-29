---
id: CAS-281
title: Investigate column-count errors in atomic insert tests
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-low'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2300'
priority: low
type: bug
ordinal: 348000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Investigate the column-count failure in the atomic insert regression suite.

**Why.** The error can prevent the suite from reaching its materialized view and rollback checks.

**Goal.** Compare the recovered cases across storage policies and repair the test fixtures.

**Details.**
- The Altinity regression suite `cas_s3_cache_atomic_insert` failed with `NUMBER_OF_COLUMNS_DOESNT_MATCH` through a materialized view during the PR #2300 CI series (item R3 of the r2-series plan, recorded in `4344c878234`).
  The notes directory `tmp/pr2300-cicd-watch/` is gone, so the original statement was not recovered.
  It is not known whether CAS is involved.

- Provenance: BACKLOG/formats-and-storage.md#cas-r2-r3-numcolumns-repro;
  the suite lives in the Altinity regression repository, not under tests/.
  Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).

- The 2026-11-22 deep study recovered two candidate fixtures.
  Archived CAS and cache-over-CAS runs show a three-expression `INSERT` aimed at eight columns.
  The planner rejects it before the materialized view runs.
  The plain-policy result and identity with the original PR #2300 statement remain unverified.
  Compare both recovered cases on all three policies with matching analyzer and transaction settings.
  Include a no-view control.
  Fix the two fixtures with explicit columns, and keep circular-view and `throwIf` rollback checks distinct.
  See `docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md`, section CAS-281.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Run both recovered cases on plain, CAS and cache-over-CAS policies. Record which fail.
- [ ] #2 Repair the fixtures and verify their view and rollback outcomes. File a CAS-only failure with a stateless repro; close a shared failure as not CAS.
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
First recorded: 2026-09-26 (f7e7a540506, by 'cas-r2-r3-numcolumns-repro')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (low). Evidence: Task text only: the suite is in the Altinity regression repository, outside the checked trees; the task says the only surviving trace is the error name and suite name.. Changes: impact:operability. Would settle it: A run of the statement pair on plain, CAS and cache-over-CAS policies, or a recent cas_s3_cache_atomic_insert CI report showing the error again..
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: archived runs recover two concrete bad INSERT fixtures and identify the shared planner throw before the view or disk processes rows.
Size: S (unchanged). Estimate: 4.5–7.5 h.
Assessment: size S, estimate 4.5–7.5 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: repair the regression fixtures and compare their actual MV and rollback outcomes across the three policies.
Finding: Archived CAS and cached CAS both fail a 3-to-8 INSERT header check before the MV. The plain control is open.
Remaining work: Run the two recovered cases unchanged on plain, bare CAS and cache-over-CAS with identical analyzer and transaction settings. Include a no-MV control for the unqualified three-expression insert. Fix the two dependent-table fixtures in the regression repo by supplying intended columns explicitly, following the existing helper at `atomic_insert/tests/steps.py:607–638`. Keep the circular-view behavior test distinct from the `throwIf` rollback case.
Links: No hard dependency. CAS-480 used the same suites for a separate hard-restart failure. A regression-repository fixture commit is small after the intended oracles are established.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-281
---
<!-- COMMENTS:END -->
