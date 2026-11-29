---
id: CAS-56.2
title: "Inspect a pool when its metadata is damaged"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:tooling'
  - 'area:fsck'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - programs/disks/CommandCaInspect.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPoolMeta.cpp
parent_task_id: CAS-56
priority: medium
type: enhancement
ordinal: 68000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A damaged pool metadata object blocks inspection and diagnosis.

**Example.** If `_pool_meta` is missing or unreadable, `cas-inspect` cannot open the pool.

**Goal.** Allow safe read-only access for diagnosis without admitting a pool.

**Details.**

- All five CA tools (`cas-fsck`, `cas-inspect`, `cas-gc-dryrun`, `cas-gc-rebuild`, `cas-drop-member`) reach the pool through `ca->store()`, i.e. `Pool::open`, which ends at `PoolMeta::createOrValidate(..., allow_mint=!read_only)` (`CA/Pool/CasPool.cpp:537`).
  Read-only opens must never mint, so an absent `_pool_meta` fails closed (`CA/Pool/CasPoolMeta.cpp:143-146`) and an undecodable one throws.
  One damaged object locks out even `cas-inspect`, which uses `openRequests()` and `layout()` and, for some keys, reads the catalog (`programs/disks/CommandCaInspect.cpp:55-61`).
  Add a raw "backend plus layout" open with no pool-meta admission for inspection tools.
- Provenance: BACKLOG/operability-and-introspection.md#pool-meta-bootstrap-blocks-dr-tools (a) (2031-triage CAS-061); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 With `_pool_meta` deleted or overwritten, `cas-inspect` can dump any key, including the damaged `_pool_meta` bytes
- [ ] #2 The raw open is read-only by construction and cannot be reached from a writable mount
- [ ] #3 Tools that need pool metadata still refuse with a message naming `_pool_meta`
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
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: programs/disks/CommandCaInspect.cpp:50 still opens through `ca->store()` then pool->openRequests()/layout(); CasPool.cpp:627 passes allow_mint=!read_only, so a missing or damaged `_pool_meta` still blocks the tool. Changes: none. Pointers stale: CasPool.cpp:537 cited; the createOrValidate call is now near :618-627.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–4.5 working days.
Assessment: size M, estimate 3–4.5 working days (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Implement an explicit read-only startup mode with raw key export and a bounded control-object diagnostic.
Finding: Raw recovery needs pre-start dispatch. Migration provides a parser precedent, not a read-only backend.
Remaining work: Add a pre-start single-command mode for explicit `cas-inspect --raw` and the diagnose-only FSCK option. Reuse the existing command splitting and option parsing before disk creation. Keep migration authority separate. Share configured key mapping and backend selection without constructing a Pool. Require read-only configuration before any mount or probe, expose only scoped read operations, and exclude `--fix` and mixed commands before dispatch.
Links: No hard prerequisite for raw export. Coordinates with CAS-56.1 for diagnostic rendering and unblocks CAS-56.4 and CAS-56. No shared implementation with CAS-32 repair. Full change is too broad for a stabilization commit.
Owner questions: 1. Is a control-object-only diagnostic with explicitly partial coverage sufficient when identity is unreadable (recommended), or should a separate inventory of known readable objects be in scope?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-56.2
---
<!-- COMMENTS:END -->
