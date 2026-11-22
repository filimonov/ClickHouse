---
id: CAS-282
title: >-
  Warn operators that a sibling local disk under `disks/` can make the CAS
  scratch path root-owned in Docker
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 01:01'
labels:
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
If a `local` disk declares a `<path>` under the same `<data-path>/disks/` tree as a CAS disk's default scratch path, the official
image's entrypoint `chown`s only that leaf; `disks/` stays root-owned, the CAS disk's scratch-dir creation fails with
`Permission denied`, and the server exits before listening. Fail-closed is correct; the ca-soak configs work around it.
`docs/en/antalya/cas/configuration.md:93` documents `cas_scratch_path` without the warning.

Provenance: BACKLOG/formats-and-storage.md#ca-scratch-path-docker-entrypoint; related CAS-102 (scratch sizing docs). Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The `cas_scratch_path` docs say to keep other local disks' paths outside `disks/<cas disk>/` or to set `cas_scratch_path` explicitly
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
