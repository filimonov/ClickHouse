---
id: CAS-164
title: Explain how to avoid unrelated remote disk probes at startup
status: Done
assignee: []
created_date: '2026-07-23'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:medium'
  - 'area:docs'
  - 'area:mounts'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-7
dependencies: []
documentation:
  - docs/en/antalya/cas/configuration.md
  - docs/en/antalya/cas/operations/troubleshooting.md
priority: low
type: docs
ordinal: 210000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An unavailable CAS disk can prevent an unrelated table from loading.

**Example.** With `search_orphaned_parts_disks = ANY`, an extra remote disk probe can fail during startup.

**Goal.** Explain the `LOCAL` setting, its trade-off, and how to retry loading.

**Details.**

- With `search_orphaned_parts_disks = ANY`, a transiently unreachable CAS disk strands the load of an unrelated table. Accepted
residual of the rev.8 lifecycle round (spec §4 blast radius); the cure is `ATTACH` or a restart. Policy disks still load normally. `LOCAL` skips extra remote disks even if they really contain orphaned data after a policy change. The guidance to keep `LOCAL`
appears nowhere under `docs/en`.

- Provenance: BACKLOG/mounts-and-lifecycle.md#disk-lifecycle-rev8-closure (accepted residual); verified 2026-09-26 against b1c34d03479 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The CAS configuration and troubleshooting docs recommend `search_orphaned_parts_disks = 'local'` and name the restart after the extra disk is available again.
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
First recorded: 2026-07-23 (87aeefac9bd, by 'disk-lifecycle-rev8-closure')

2026-12-01: the verified retry-without-restart procedure moved to CAS-603; this task now covers the `local` recommendation and the restart advice.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit c892b184093d; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `26a6f5fca364` (source commit `e9776ab68f74` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep search_orphaned_parts_disks over cas-pr1 docs/en returns nothing. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 45–55 min.
Assessment: size XS, estimate 45–55 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Document how to limit unrelated remote disk probes and how to retry a failed table load after recovery.
Finding: Use 'local' to skip extra remote probes. Policy disks still load normally, and a failed load needs a fresh attempt.
Remaining work: Add a short table-setting example using `search_orphaned_parts_disks = 'local'` in `docs/en/antalya/cas/configuration.md`, linked from the startup symptom in troubleshooting. Explain that this preserves the check on extra local disks while omitting extra remote disks, including remote disks that really do contain orphaned data after a policy change.
Links: No prerequisite. CAS-114 shares the setting but handles duplicate discovery on a reachable read-only shadow disk. CAS-149.1 handles disk initialization aborting the server, an earlier failure. Suitable for a stabilization docs commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-164
---
<!-- COMMENTS:END -->
