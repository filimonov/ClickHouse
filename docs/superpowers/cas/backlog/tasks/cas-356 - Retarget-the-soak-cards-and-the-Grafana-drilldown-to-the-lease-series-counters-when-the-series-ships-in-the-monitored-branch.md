---
id: CAS-356
title: "Update soak and Grafana to use current lease counters"
status: To Do
assignee: []
created_date: '2026-10-09 07:51'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:low'
  - 'area:soak'
  - 'area:grafana'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: medium
type: task
ordinal: 450000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Some soak verdicts and dashboards use old counter names. This can make their signals misleading.

**Why.** The card reads `CASRootCompareSwap`, while the product exposes `CASRootOverwrite`.

**Goal.** Retarget the consumers when the monitored image has the new counters.

**Details.**
- Current correction: `CASRootOverwrite` and `CASGCOverwrite` exist in `cas-pr1` `ProfileEvents.cpp:926,937`. The nightly image remains unverified.
- Retarget saved as an 11-file diff: `.superpowers/sdd/2026-10-09-cas-lease-pr16-remove-observability-stack/pr16-master-retarget.diff` (cards s06_s08, s15, s19, s23, s34, s36, s39, s41; `utils/ca-soak/scenarios/README.md`; `utils/cas-grafana/casgrafana/drilldown.py`; `utils/cas-grafana/dashboards/cas-drilldown.json`).

- Name changes:
- `CASRootCompareSwap` → `CASRootOverwrite` (`CASRootCompareSwapConflict` stays). Also in s41 and `scenarios/README.md`.
- `CASGCCompareSwap` → `CASGCOverwrite` (`scenarios/README.md`).
- `CASRemount*` → `CASMountReacquireAttempts`/`Succeeded`/`Failed` (s39, drilldown).
- `CASMountRenewalDeadlineExceeded` removed (s39, drilldown); drilldown "Fence lost post-write" reads `CASRequestFenceLostPostWrite`.

- s06's gate on `CASRootCompareSwap` never checked anything: the counter had no producer, so the s08 "CAS contention bounded" verdict was always inconclusive. After the retarget it compares `CASRootCompareSwapConflict` with `CASRootOverwrite` and can fail.

- Blocker: `utils/cas-grafana/tests/test_drilldown.py::GcRows.test_build_passes_checks_with_repo_names` validates dashboard names against this repo's own `src/Common/ProfileEvents.cpp` (cas-gc-rebuild), which never receives the series. Make the check read the monitored branch's source through an env override such as `CAS_PROFILE_EVENTS_CPP` (default: the repo file), so the retarget and the test can be green together.

- Update 2026-11-21: The lease-series counters (CASRootOverwrite, CASGCOverwrite) now exist in ProfileEvents.cpp on work/antalya-26.8/cas-blob-intents; the trigger for this retarget may be met once that branch is the monitored one.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The saved diff and the test change are applied in one commit once the series is in the nightly image
- [ ] #2 `utils/cas-grafana` unittest and ca-soak pytest are green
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
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Common/ProfileEvents.cpp:925,936 now defines CASRootOverwrite and CASGCOverwrite (the series exists on that branch); soak cards still read the old names (s06_s08_manifest_parts.py:150, s34_s35_d1_churn.py:340 use CASRootCompareSwap).. Changes: impact:operability; description: Update paragraph appended. Would settle it: Whether the series is already in the nightly image the soak monitors (the task's trigger condition); the 11-file saved diff was not opened..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the saved diff targets an undelivered mount counter set and would replace two gates already updated in the harness.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Refresh the consumers against a named monitored binary and replace only the counters whose present-day producers match the intended measurement.
Finding: Saved diff would remove live remount signals and undo two working gates. Validate against the actual monitored binary.
Remaining work: Revise AC1 to apply an adapted patch once a binary tag/SHA and dashboard data source are identified. Keep real mount remount/deadline counters and same-epoch S39 recovery on these lines. Reuse `utils/ca-soak/soak/signals.py:187–250` to require the declared events, including zero-valued ones.
Links: CAS-289.1 owns the board, CAS-289.3 the intent-generation panel gaps, and CAS-344 the S39 fault semantics. A minimal fence-selector and checker update for a confirmed 26.8 base target could be a stabilization commit.
Owner questions: 1. Which exact server revision should the default tooling target, 26.6, 26.8 base, or the generation-4 intent build, and are multiple versions expected behind the same dashboard?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-356
---
<!-- COMMENTS:END -->
