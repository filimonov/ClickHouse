---
id: CAS-174
title: Resolve soak container names at call time
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:tooling'
  - 'confidence:solid'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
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
references:
  - utils/ca-soak/soak/chaos.py
  - utils/ca-soak/soak/pool.py
  - utils/ca-soak/scenarios/framework/observe.py
  - utils/ca-soak/scenarios/framework/lifecycle.py
  - tests/integration/test_gcs_live/test.py
priority: low
type: chore
ordinal: 227000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Give the soak harness one source for container names.

**Why.** Import-time names can ignore environment changes and direct commands to the wrong container.

**Goal.** Resolve names at call time and cover the object filter with a local stub test.

**Details.**
- Default container names are duplicated in `soak/chaos.py` (`_DEFAULT_CONTAINER`, :35), `soak/pool.py` (:37) and `scenarios/framework/observe.py` (:38, :56). `observe.RUSTFS_CONTAINER` is an import-time constant still used directly by `s15_s18_shards_lifecycle.py:156`, `s28_s33_corner.py:472`, `s34_s35_d1_churn.py:218` and `scripts/t8_s44_stuck_removing_discrimination.py:32`, although `observe.rustfs_container` exists for exactly this. `lifecycle.DEFAULT_FSCK_CONTAINER` (`scenarios/framework/lifecycle.py:18`) has no user.
- The `object_kind != 'none'` filter in `test_gcs_live` (`test.py:554`) has no stub-driven local coverage.
- Provenance: BACKLOG/gcs.md#environment 'Harness debt'.
- Verified 2026-09-26 against 8b87aa15d21.
- Update 2026-11-21 (stale in this checkout; four users and `DEFAULT_FSCK_CONTAINER` remain): Remaining scope: drop `observe.RUSTFS_CONTAINER` (then reported as 2 users: `s15_s18_shards_lifecycle.py:156`, `scripts/t8_s44_stuck_removing_discrimination.py:32`), collapse the three duplicated default names (soak/chaos.py, soak/pool.py, observe.py) into one module, add the object_kind != 'none' stub test.
- That update said `DEFAULT_FSCK_CONTAINER` was already gone; it is present in this checkout.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 One module owns the default container names; every caller resolves them at call time
- [ ] #2 `RUSTFS_CONTAINER` and `DEFAULT_FSCK_CONTAINER` are removed; `utils/ca-soak/tests` pass
- [ ] #3 A local stub test covers the `object_kind != 'none'` filter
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `observe.RUSTFS_CONTAINER` is 2026-09-02 (9f87032fde6); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: utils/ca-soak: observe.py:39 RUSTFS_CONTAINER still defined; used at scenarios/cards/s15_s18_shards_lifecycle.py:156 and scripts/t8_s44_stuck_removing_discrimination.py:32; defaults still duplicated in soak/chaos.py:35, soak/pool.py:37, observe.py:49. DEFAULT_FSCK_CONTAINER no longer exists (only a comment in framework/checkpoint.py:23); s28 and s34 no longer use the constant.. Changes: impact:operability; description: Update paragraph appended. Pointers stale: s28_s33_corner.py:472 and s34_s35_d1_churn.py:218 no longer use observe.RUSTFS_CONTAINER; lifecycle.DEFAULT_FSCK_CONTAINER already removed. The worktree cas-pr1 has no utils/ca-soak; checked in the m….
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S -> M (label updated). Estimate: 7–11 h.
Assessment: size S -> M, estimate 7–11 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Group container routing with the harness delivery and track the live-GCS predicate regression as independent test work.
Finding: Four RustFS literals still bind at import. Sampling can hit the default stand, and the GCS stub never checks the filter.
Remaining work: Use one small harness module for the Compose name formula and node, RustFS, fsck and sample-list lookups. Preserve explicit overrides and node counts. Let checkpoints use the active cluster nodes for default samples, with the explicit sampling override resolved at the call. Convert hard-coded harness targets, including scratch callers in scope, and resolve the selected fault target once for fault and recovery.
Links: Overlaps CAS-507 on stand and profile delivery, and CAS-304 on proving the intended replica was faulted. No hard prerequisite. The GCS stub can land as a small independent test commit.
Owner questions: 1. Should the one-off `scripts/t8_*` repros support arbitrary stands, or stay pinned with an explicit project precondition?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-174
---
<!-- COMMENTS:END -->
