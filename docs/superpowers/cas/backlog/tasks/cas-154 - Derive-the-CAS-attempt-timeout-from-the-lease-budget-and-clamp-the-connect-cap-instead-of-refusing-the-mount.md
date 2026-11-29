---
id: CAS-154
title: 'Derive safe CAS attempt and connect timeouts from the lease'
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'touches:settings'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-0
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedSettings.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequestBudget.cpp
  - tests/integration/test_cas_s3/configs
  - 'https://github.com/Altinity/ClickHouse/pull/2300'
documentation:
  - docs/en/antalya/cas/configuration.md
priority: medium
type: enhancement
ordinal: 197000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some combinations of lease and connection timeouts make a CAS disk refuse to mount. Operators must calculate a compatible budget themselves.

**Example.** The PR #2300 run-3 triage used `connect_timeout_ms` 1000 in `test_cas_s3` as an interim fix.

**Goal.** Let the disk derive an attempt timeout and connect cap that fit the lease with useful scheduling slack. Show operators the effective values.

**Details.**
- Operators set the TTL, renewal period, margin, and `attempt_timeout_ms`. The attempt default is 5000 ms and must be at least 1 (`CA/ContentAddressedSettings.cpp:84`, `:245-248`; now `ContentAddressedSettings.cpp:93,298`). The connect cap is `min(connect_timeout_ms, attempt)`.
- The mount refuses `period + 2 x (attempt + 2 x cap) + margin >= TTL` when background renewal is enabled. The original report said `connect_timeout_ms >= 2 s` cannot mount under the old defaults. This is not true at the current 40 s TTL and 10 s period.
- Proposed: `attempt_timeout_ms = 0` selects auto: `(TTL - period - margin)/5 - 2 x cap`, so five attempts fit the renewal window. Solve attempt and cap together and reserve positive scheduling slack. Clamp the connect cap to the lease budget and log one Warning at mount.
- Show the effective cap in `system.cas_mounts` and the "budget in effect" log line. The latter already includes the cap in `Backend/CasRequestBudget.cpp:107`.
- Document fencing latency: observation = TTL + TTL/20 + period/2; GC fence-out = TTL + TTL/20 + period. The current migration docs already state the GC formula; check the observation formula before changing docs.
- Provenance: `BACKLOG/mounts-and-lifecycle.md#mount-lease-budget-derived-timeout`. Verified 2026-09-26 against `b1c34d03479` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A disk with an oversized `connect_timeout_ms` mounts with a safe clamped cap and one Warning
- [ ] #2 `attempt_timeout_ms = 0` selects the derived value, and the effective value is visible in `system.cas_mounts`
- [ ] #3 The configuration docs state both fencing-latency formulas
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
First recorded: 2026-09-26 (43b3a043935, by 'mount-lease-budget-derived-timeout')

2026-10-08: 9b (branch `fix/antalya-26.6/cas-operator-budget-contract`) prints the derivation at mount; the connect-cap clamp is not in it. Opens after https://github.com/Altinity/ClickHouse/pull/2517 merges.

2026-11-11 defaults review: a larger attempt timeout makes outages worse through the reserve: 10 s instead of 5 s at 120/40 moved the first INSERT error from 84 s to 77 s and raised the count from 39 to 51 (`l120_att10_hang90`); 3 s at 30/10 changed nothing visible (`def_att3_hang30`). otel.demo: 14.7M PUTs in 7 days, max 3.1 s, none over 5 s. Report: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (worktree ~/workspace/ClickHouse/cas-297-defaults); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedSettings.cpp:283-286 still rejects attempt_timeout_ms == 0 (must be >= 1), so no auto/derived mode; default 5000 at :92; note 2026-10-08 says the connect-cap clamp is not in 9b. Changes: none. Pointers stale: ContentAddressedSettings.cpp:84 and :245-248 are now :92 and :283-286.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: auto and clamping are open, but the 2 s trigger and fencing-doc requirement are stale, and a valid clamp needs explicit scheduling slack.
Size: S -> M (label updated). Estimate: 2–2.5 days.
Assessment: size S -> M, estimate 2–2.5 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Specify the derivation and a positive operating reserve, and replace the 2 s example with boundaries for the target release.
Finding: The 2 s case already fits at 40/10. Auto is absent, and a clamp at the legal edge leaves just 4 ms of slack.
Remaining work: Resolve the raw S3 limit and configured attempt once in `openPoolView`, before constructing the backend. Treat zero as auto only at the settings boundary and keep the effective validator strict. In auto mode allocate an envelope first (five envelopes if the owner keeps that policy), then solve attempt and cap together. With an unbounded connect request and no extra clamp, the cap equals the attempt, so their envelope is three times the attempt.
Links: The #2517 prerequisite shipped on both local lines. CAS-297 owns defaults, CAS-353 the budget log contract, CAS-405.3/CAS-480 the renewal cadence, and CAS-343/CAS-486 the physical transport bound.
Owner questions: 1. Preserve 5000 as the default with opt-in auto, or make auto the release default? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-154
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Connect and request timeouts are resolved separately (configuration policy).
Exposure: S3-backed CAS disks.
Fix: 2-2.5 days.
Effect on this task: The 26.6 clamp policy is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
