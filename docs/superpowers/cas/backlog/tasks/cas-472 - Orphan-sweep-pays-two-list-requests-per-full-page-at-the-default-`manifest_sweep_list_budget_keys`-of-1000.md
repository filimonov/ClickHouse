---
id: CAS-472
title: Avoid a second list request on default orphan-sweep pages
status: To Do
assignee: []
created_date: '2026-11-13 01:20'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'origin:review'
  - 'impact:cost'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1d'
dependencies: []
priority: low
ordinal: 577000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Default orphan-sweep pages can require an extra object-store request.

**Example.** A 1000-key page plus its sentinel exceeds a 1000-key store response.

**Goal.** Avoid the extra request without surprising users who set a budget.

**Details.**
- Choose how the budget should behave.
- Original evidence and design context follow.

The orphan sweep passes the user setting manifest_sweep_list_budget_keys (default 1000) as the page size of one list. A full page of 1000 keys plus its sentinel does not fit one store response of 1000 keys, so it costs two requests; every other CAS list walk uses CasOperation::kCasListPageKeys (999) since PR https://github.com/Altinity/ClickHouse/pull/2831 (wave 1, story G). Options: default 999; or keep the budget and cap the page at 999 inside the sweep. Needs a decision because it changes a user setting's default or its meaning. Found by the Task 8 review of wave 1 (tmp/prbundle/wave1/review/task8-review.md).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedSettings.cpp:68 manifest_sweep_list_budget_keys default still 1000; Gc/CasGc.cpp:3793-3798 passes it to the sweep as its list budget, while CasOperation::kCasListPageKeys (999) is used by the other walks. Changes: impact:cost; label needs:decision. Owner question: Default manifest_sweep_list_budget_keys to 999, or keep 1000 and cap the sweep page at 999 inside the sweep?
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> S (label updated). Estimate: 3–6.5 h + CI.
Assessment: size S, estimate 3–6.5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: needs owner decision: Set both defaults to 999 to save a request on each continuing default S3 page while preserving explicitly configured sweep throughput.
Finding: A continuing S3 page of 1,000 needs a second response for the sentinel. Use 999 by default and preserve overrides.
Remaining work: Prefer changing the XML setting and bare `PoolConfig` default to `CasOperation::kCasListPageKeys` (999, `CA/Backend/CasRequests.h:335`–337), retaining zero-disable and explicit higher values. A planner-side cap would also optimize disks with explicit 1,000, but would silently reduce every larger configured budget to 999, since this is a single-page planner.
Links: No prerequisites or blockers found. CAS-29.13 delivered the batch/sentinel and prefetch work on 26.8; CAS-91 changes the separate nomination byte budget in the same planner; CAS-237 concerns unrelated wholesale-delete pagination.
Owner questions: 1. Change the default to 999 while preserving explicit budgets (recommended), or keep 1,000 in configuration and cap every effective sweep page at 999?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-472
---
<!-- COMMENTS:END -->
