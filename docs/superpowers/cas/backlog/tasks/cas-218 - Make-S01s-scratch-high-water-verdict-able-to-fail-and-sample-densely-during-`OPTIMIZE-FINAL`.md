---
id: CAS-218
title: "Make S01 detect excessive scratch space during a merge"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s01_s02_huge_blob.py
  - utils/ca-soak/scenarios/framework/sampler.py
priority: low
type: bug
ordinal: 276000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** S01 can report a passing scratch-space verdict without checking a limit.

**Why.** Any nonempty sample produces a `pass`, even if scratch use is excessive.

**Goal.** Measure the merge window and fail when the scratch peak exceeds a justified limit.

**Details.**
- S01's "scratch high-water" verdict is hard-coded `"pass"` whenever any sample exists (`utils/ca-soak/scenarios/cards/s01_s02_huge_blob.py:168-174`), and the sampler defaults to 30 s (`scenarios/framework/sampler.py:33`). S01 requests 2 s (`utils/ca-soak/scenarios/cards/s01_s02_huge_blob.py:100`), but other probes can delay it, so the `OPTIMIZE FINAL` spike can still fall between samples. A green that cannot go red is not evidence (AGENTS.md §2.11).
- Provenance: BACKLOG/testing-and-ci.md [soak-harness-minors] (S01 sub-point); verified 2026-09-26 against 8b87aa15d21. Related: CAS-100.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The verdict compares the peak against a bound derived from the blob size and fails above it
- [ ] #2 Sampling during the merge is dense enough that a synthetic scratch spike of the merge's length is caught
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
First recorded: 2026-09-26 (5245fbc7a76, by 'soak-harness-minors')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scenarios/cards/s01_s02_huge_blob.py:173-174 Verdict('scratch high-water', ..., 'pass') is a literal; scenarios/framework/sampler.py:33 interval_s=30.0 default.. Changes: impact:operability; label quick-win.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> M (label updated). Estimate: 7–10 h + stand time.
Assessment: size XS -> M, estimate 7–10 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Make the S01 gate use a measured CAS scratch ceiling and a dedicated probe with demonstrable merge-window coverage.
Finding: S01 asks for 2 s but blocks on other probes. Only full merges, and a mixed-directory peak always passes.
Remaining work: Add a small local-staging-only probe for S01, using effective scratch paths and explicit container identities. Baseline per node before the write, keep valid zero and unavailable distinct, and bracket insert and merge separately. Isolate scratch capture from remote pool scans and SQL, use monotonic sample intervals and bounded probe duration, and require observed per-node coverage and sampler completion before accepting a green.
Links: CAS-100 shares S01 phase boundaries and verification runs. CAS-101 shares the need for a CAS-only probe and CAS-102 supplies the staging-budget model. None must land first.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-218
---
<!-- COMMENTS:END -->
