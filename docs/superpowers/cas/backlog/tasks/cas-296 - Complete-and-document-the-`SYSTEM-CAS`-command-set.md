---
id: CAS-296
title: 'Complete and document the `SYSTEM CAS` command set'
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'area:docs'
  - 'complexity:epic'
  - 'risk:medium'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:more'
milestone: m-7
dependencies: []
references:
  - src/Parsers/ASTSystemQuery.h
  - src/Access/Common/AccessType.h
  - src/Interpreters/InterpreterSystemQuery.cpp
documentation:
  - docs/en/sql-reference/statements/system.md
  - docs/en/antalya/cas/operations/troubleshooting.md
priority: medium
type: feature
ordinal: 373000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators lack explicit CAS mount and unmount commands and a single reference for all CAS commands.

**Example.** `SYSTEM CAS MOUNT` and `SYSTEM CAS UNMOUNT` are absent from `ASTSystemQuery`.

**Goal.** Complete the command set and document each command's behavior in one operator reference.

**Details.**
- Seven verbs exist (`src/Parsers/ASTSystemQuery.h:154-160`, now `:172-178`; access types `src/Access/Common/AccessType.h:355-361`): `GC RUN`, `GC REBUILD`, `GC STOP`, `GC START`, `FSCK`, `FORGET`, and `DROP POOL MEMBER`.
- The original review said all seven were in `docs/en/sql-reference/statements/system.md`. That path is absent in the current tree; `docs/en/antalya/cas/configuration.md:485-486` lists them. CAS-296.2 owns the complete operator reference.
- CAS-296.1 owns `MOUNT` and `UNMOUNT`. Per-verb fixes stay in CAS-54 (stop a running round), CAS-55 (FSCK timeouts), CAS-132 (GC RUN outcome column), and CAS-156.3 and CAS-157 (DROP POOL MEMBER).
- Provenance: `umbrella-roadmap.md` section 7 bullet `SYSTEM CAS ...` commands; filed 2026-09-26 by user decision. Verified 2026-09-26 against `c16a2589f56` (`cas-gc-rebuild`) and `8d62c314ec1` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `SYSTEM CAS MOUNT` and `SYSTEM CAS UNMOUNT` exist alongside the seven current verbs
- [ ] #2 One operator page lists every verb with its preconditions, privilege, result columns and failure modes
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

Identifier trace: the earliest docs mention of `ASTSystemQuery` is 2026-06-17 (27eef9df8fc); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Parsers/ASTSystemQuery.h:172-178 has CAS_GC_RUN/REBUILD/DROP_POOL_MEMBER/FSCK/FORGET/GC_STOP/GC_START and no CAS_MOUNT/CAS_UNMOUNT (AC1 open). Changes: none. Links: Child CAS-296.1 carries MOUNT/UNMOUNT; AC2 docs page not checked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 2–3 weeks incl. children.
Assessment: size XL, estimate 2–3 weeks (bucket more), complexity high, risk medium, certainty high.
Recommendation: schedule: Use this as the delivery umbrella for the lifecycle commands and the operator reference, with separate milestones for the two children.
Finding: Seven verbs have SQL entries; MOUNT and UNMOUNT and a consolidated operations reference are still missing.
Remaining work: Settle the disk lifecycle contract in CAS-149, then implement the verbs and dedicated access checks in CAS-296.1 with tests for clean lease farewell, remount, outstanding work and RBAC. Land the current-verb operations reference through CAS-296.2 independently and add the new entries when their contract ships.
Links: CAS-149 gates CAS-296.1, and both CAS-296.1 and CAS-296.2 satisfy umbrella criteria. CAS-54, CAS-55 and CAS-132 own behavior fixes exposed by the docs. CAS-156.3 and CAS-157 already delivered their scoped decommission fixes.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-296
---
<!-- COMMENTS:END -->
