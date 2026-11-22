---
id: CAS-60
title: >-
  Document the `clickhouse-disks` exit-code contract and the five `cas-*`
  subcommands
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-7
dependencies:
  - CAS-59
references:
  - docs/en/operations/utilities/clickhouse-disks.md
  - docs/en/antalya/cas/operations/debugging.md
priority: low
type: docs
ordinal: 74000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`docs/en/operations/utilities/clickhouse-disks.md` documents neither the non-interactive exit-code contract nor `cas-fsck`, `cas-inspect`,
`cas-gc-dryrun`, `cas-gc-rebuild` and `cas-drop-member`. They are described only in `docs/en/antalya/cas/operations/debugging.md:242`.

Provenance: BACKLOG/operability-and-introspection.md#disks-exit-code-truncation item 2; verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `clickhouse-disks.md` states the exit-code contract, including that a later success in one batch does not clear an earlier failure
- [ ] #2 `clickhouse-disks.md` lists the five `cas-*` subcommands with a link to the CAS debugging page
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

Identifier trace: the earliest docs mention of `cas-gc-rebuild` is 2026-07-03 (11681d28eba); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 docs/concepts/features/tools-and-utilities/clickhouse-disks.mdx has 0 matches for 'cas-' or 'exit code'. Changes: none. Pointers stale: docs/en/operations/utilities/clickhouse-disks.md does not exist on this branch; the page is docs/concepts/features/tools-and-utilities/clickhouse-disks.mdx.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–2.5 h.
Assessment: size XS -> S, estimate 1.5–2.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Update the utility reference for the shipped batch contract and all six intent HEAD commands, with migration's preflight called out.
Finding: Utility MDX omits the shipped CAS latch and six verbs. The migration-only batch check runs before the latch.
Remaining work: Add anchored status and CAS command sections to the current English utility reference. Describe the latch and continuation, ordinary and unknown-command diagnostics, and the status scope after startup. List the six supported verbs for the CAS build. Link the first four to the CAS debugging guide and the final two to the decommission and generation-4 migration anchors.
Links: CAS-59 is the listed dependency, but its 26.6 residual does not block documentation of the current 26.8 behavior. CAS-61 owns any upstream behavior change. CAS-57 and CAS-58 overlap the inspection entry only.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-60
---
<!-- COMMENTS:END -->
