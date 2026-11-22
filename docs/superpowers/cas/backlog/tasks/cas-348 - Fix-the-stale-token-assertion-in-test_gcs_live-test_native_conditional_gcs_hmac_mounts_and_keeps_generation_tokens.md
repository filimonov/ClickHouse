---
id: CAS-348
title: >-
  Fix the stale token assertion in test_gcs_live
  test_native_conditional_gcs_hmac_mounts_and_keeps_generation_tokens
status: To Do
assignee: []
created_date: '2026-10-08 06:17'
updated_date: '2026-11-22 01:01'
labels:
  - 'area:gcs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:ci'
  - 'area:testing'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-low'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: task
ordinal: 442000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The live-GCS test asserts the old `cas_log.token` shape; since 2026-09-05 the column holds `generation:<n>`. The test mounts, inserts, merges and drops correctly and fails only on its last assertion. Found on 2026-10-08 while running the acceptance of the lease series PR 6 (absence per verb); an A/B with the base classifier fails the same way, so it is pre-existing. One-line test fix.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The test passes against real GCS with ci/local.env credentials
<!-- AC:END -->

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
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (low). Evidence: test exists at tests/integration/test_gcs_live/test.py:1078; helper at :548-555 filters cas_log tokens and checks numeric-domain evidence. Changes: label area:tests -> area:testing. Would settle it: whether _opaque_generation_evidence accepts the `generation:<n>` prefix; needs a live-GCS run or reading that helper.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + live lane.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Fix the shared generation oracle before using the credentialed GCS lanes as release evidence.
Finding: Tagged generations fail the shared check on both releases and HEAD. The fixture accepts a bare zero.
Remaining work: In `_opaque_generation_evidence`, require the full tagged form `generation:[1-9][0-9]*` with ASCII digits. Keep counting every selected token, retain stable digest equality across event kinds, and keep raw values inside the traceback-hidden helper. The intent identity codec has a 20-digit limit (CA/Backend/CasEtag.cpp:46–47,64–70), which can also be asserted in the intent fixture.
Links: Unblocks CAS-172, especially CAS-172.1 and CAS-172.2. CAS-450 explicitly excludes the live gate. No product prerequisite. Suitable for a single stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-348
---
<!-- COMMENTS:END -->
