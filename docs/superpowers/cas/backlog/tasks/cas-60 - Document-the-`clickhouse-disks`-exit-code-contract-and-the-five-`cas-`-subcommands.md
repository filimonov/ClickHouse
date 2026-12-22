---
id: CAS-60
title: Document CAS disk commands and their exit status
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:low'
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
**Problem.** The main `clickhouse-disks` reference omits CAS commands and the batch exit-status contract.

**Example.** An operator cannot find `cas-fsck` or learn whether a later successful command clears a failure there.

**Goal.** Document the shipped commands and their status behavior in the current utility reference.

**Details.**
- The former path `docs/en/operations/utilities/clickhouse-disks.md` does not exist on this branch. Use `docs/concepts/features/tools-and-utilities/clickhouse-disks.mdx`.
- `docs/en/antalya/cas/operations/debugging.md:242` was the former reference for `cas-fsck`, `cas-inspect`, `cas-gc-dryrun`, `cas-gc-rebuild` and `cas-drop-member`. The build now also registers `cas-migrate-pool`.
- Describe the CAS failure latch, batch continuation, ordinary and unknown-command diagnostics, and status scope after startup. The migration-only batch check precedes the latch.
- Provenance: `BACKLOG/operability-and-introspection.md#disks-exit-code-truncation` item 2; verified 2026-09-26 against `59494ebf366` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The utility reference states the batch exit-status contract, including that later success does not clear an earlier CAS failure
- [ ] #2 The reference lists all six `cas-*` commands and links to their CAS guidance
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

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit b80e9e051812; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `aeb57a43f037` (source commit `d1f6017f5c91` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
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
