---
id: CAS-468
title: Resolve three failing Swarms regression scenarios
status: To Do
assignee: []
created_date: '2026-11-12 21:36'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - 'confidence:plausible'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: low
type: bug
ordinal: 573000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Resolve three failing Swarms regression scenarios on `antalya-26.8`.

**Why.** These failures obscure the regression job's result.

**Goal.** Fix the scenarios or mark expected failures with a public issue.

**Details.**
- The jobs mount no CAS disk. Scenarios: /swarms/feature/cluster discovery/check cluster discovery with wrong cluster name (Code: 279 ALL_CONNECTION_TRIES_FAILED, exitcode 23 where 33 is expected, swarms/tests/cluster_discovery.py:322); /swarms/feature/node failure/cpu overload; /swarms/feature/node failure/cpu overload all swarm nodes (AssertionError after about 5 min). Jobs 131374909292 (aarch64) and 131386694514 (release). Same three on base antalya-26.8 run 43246617309 (jobs 131295799442, 131294955447) and on run 43091569224. PR https://github.com/Altinity/ClickHouse/pull/2831 @d8cbdfae3ec, run 43248330323; triage tmp/prbundle/wave1/ci/triage.md. CAS-450 AC 7 needs a public issue link.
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
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task notes: the same three Swarms scenarios fail on base antalya-26.8 runs 43246617309 and 43091569224; CAS-450 note 2026-11-13 says CAS-468 did not recur in run 43379266824. Changes: size unset -> small (S): fix or xfail of three scenarios; cause not investigated; risk set to low; confidence set to plausible; impact:operability; type unset -> bug: scenarios fail on the base branch, not CAS. Size: S. Would settle it: a current antalya-26.8 run showing whether the three scenarios still fail (they did not recur on 2026-11-13); a public issue link (CAS-450 AC7).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 8.5–13.5 h + CI wall time.
Assessment: size S -> M, estimate 8.5–13.5 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Fix the two CPU scenarios' fault lifetime in the regression repository and confirm the intended wrong-cluster error with the Swarms owner.
Finding: The later Swarms jobs were skipped. Older traces show both CPU scenarios time out before cleanup resumes the workers.
Remaining work: Split the test work by failure mechanism and attach the public regression issue link to CAS-450. For wrong name, get the full current failure trace and retain discovery and rejection assertions. If the intended contract allows rejection during initial connection setup, update the 26.8 expectation for the confirmed path and explicitly exercise both query forms. If code 33 is required, investigate the admission versus execution change first.
Links: Unblocks CAS-450 public issue accounting. CAS-465 is a different leaf in the same job and shares artifacts. No CAS stabilization product commit.
Owner questions: 1. For wrong-cluster discovery, should Antalya 26.8 accept code 279 as correct rejection or require code 33 from the execution path? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-468
---
<!-- COMMENTS:END -->
