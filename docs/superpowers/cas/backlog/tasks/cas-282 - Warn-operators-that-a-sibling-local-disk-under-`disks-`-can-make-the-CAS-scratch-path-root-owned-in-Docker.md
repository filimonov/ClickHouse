---
id: CAS-282
title: Warn about Docker scratch directory ownership
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:medium'
  - 'area:docs'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
documentation:
  - docs/en/antalya/cas/configuration.md
priority: low
type: docs
ordinal: 349000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A sibling local disk can leave the CAS scratch directory's parent owned by root in Docker.

**Example.** The server cannot create its scratch directory, reports `Permission denied`, and exits before listening.

**Goal.** Help operators choose a writable scratch path or avoid the ownership conflict.

**Details.**
- If a `local` disk has a `<path>` under `<data-path>/disks/`, the official image entrypoint can `chown` only that leaf. The shared `disks/` parent remains root-owned, blocking the default CAS scratch path.
- Failure is intentional; the `ca-soak` configurations work around it. `docs/en/antalya/cas/configuration.md:93` documents `cas_scratch_path` without this warning.
- Keep sibling local disk paths outside the shared `disks/` tree, or set a writable `cas_scratch_path` explicitly. Merely keeping them outside `disks/<cas disk>/` does not avoid the shared-parent problem.
- Provenance: `BACKLOG/formats-and-storage.md#ca-scratch-path-docker-entrypoint`; related CAS-102 covers scratch sizing docs. Verified 2026-09-26 against 8b87aa15d21 (`cas-gc-rebuild`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Document the shared-parent ownership risk and a writable path or `cas_scratch_path` override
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
First recorded: 2026-08-04 (b4420fe512a, by 'ca-scratch-path-docker-entrypoint')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 9bbe10f323bc; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `9a2a2825218f` (source commit `7ab28cb6d354` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 configuration.md:93 documents cas_scratch_path with no Docker/disks-ownership warning. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the mount path and entrypoint ownership sequence still reproduce the premise by inspection, and the public warning is absent.
Size: XS (unchanged). Estimate: 30–50 min.
Assessment: size XS, estimate 30–50 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: add a short Docker ownership note beside the scratch setting with a writable-path example.
Finding: The root-owned shared disks/ parent blocks eager scratch creation. A different sibling beneath disks/ still triggers it.
Remaining work: Add an operator note near `cas_scratch_path` in `docs/en/antalya/cas/configuration.md`. Explain the shared parent and scope the example to a root-started entrypoint that drops privileges. Show a sibling `local` disk under `/var/lib/clickhouse/local_disks/` or a per-disk scratch override such as `cas-scratch/cas/` under a writable data directory.
Links: No dependencies. CAS-102 adds scratch space sizing and S3 staging guidance beside the same setting. The two documentation changes fit one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-282
---
<!-- COMMENTS:END -->
