---
id: CAS-339
title: >-
  CI: regression jobs check out clickhouse-regression at the floating `release`
  ref, so tests for unmerged functions turn every antalya-26.6 PR red
status: To Do
assignee: []
created_date: '2026-10-01 17:03'
updated_date: '2026-11-22 00:59'
labels:
  - ci
  - 'area:ci'
  - 'risk:low'
  - 'confidence:solid'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
priority: low
ordinal: 432000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Observed 2026-10-01 on PR #2463 (also any PR on antalya-26.6 after 05:10Z): cas_aggregate_functions_1 and cas_s3_cache_aggregate_functions_1 fail on release and aarch64 because clickhouse-regression commit 57cff3f90a added uniqApacheHLL coverage, and the function exists only in the open PR #2398. 3194 UNKNOWN_FUNCTION failures per variant, everything else passes or is XFail; #2455 ran on regression 1029b41ba4 and passed. Evidence: tmp/ci-2463/rca.md. Fix: pin the regression checkout to a commit (bump deliberately) or make the regression suite gate new-function tests on the server version; until then every antalya-26.6 PR shows these two reds.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Regression workflow checks out clickhouse-regression at a pinned commit or the suite skips tests for functions the server does not have
- [ ] #2 cas_aggregate_functions_1 green on a PR without #2398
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
2026-10-01 owner: not ours — the clickhouse-regression maintainers own the release ref; the reds disappear once PR #2398 (uniqApacheHLL) merges. Kept only as the explanation for cas_aggregate_functions_* reds on antalya-26.6 PRs in the meantime.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: The task's own note: reds vanish once the uniqApacheHLL PR merges; src/AggregateFunctions/AggregateFunctionUniqApacheHLL.cpp exists on cas-pr1 (26.8 line). Regression checkout ref comes from inputs.ref (.github/workflows/regression-reusable-suite.yml:123-124). Changes: area set to ci; size unset -> small (S): pin the ref in the caller; risk set to low; confidence set to solid; impact:operability. Size: S. Would settle it: Whether the uniqApacheHLL PR is merged into antalya-26.6 (cannot be checked from the 26.8 worktree).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: obsolete -> obsolete (high), unchanged.
Size: S -> XS (label updated). Estimate: 20–30 min.
Assessment: size S -> XS, estimate 20–30 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: The owner treated this as a temporary incident, and PR #2398 is already in the checked 26.6 release history. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: PR 2398 merged into 26.6 on October 7. Both workflows still float release, and the suite gates on version.
Remaining work: Record the merge and close the incident. If CI maintainers want reproducibility as a separate task, pin the full regression SHA in the PR and branch callers for both architectures and define who advances it. Verify all four architecture/storage combinations of shard 1 using both the intended server artifact and the reported suite SHA. Keep ordinary suite failures visible. No server, CAS format or GC changes.
Links: #2398 is already merged on 26.6. CAS-445 shares the floating input with a different numerical failure. CAS-450 owns the wider regression gate. No CAS dependency or stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-339
---
<!-- COMMENTS:END -->
