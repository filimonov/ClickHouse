---
id: CAS-291
title: Make CAS system tables easier to understand
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 17:21'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'area:docs'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'needs:decision'
  - 'impact:ux'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - src/Interpreters/ContentAddressedGarbageCollectionLog.cpp
  - src/Interpreters/ContentAddressedLog.cpp
documentation:
  - docs/en/antalya/cas/operations/monitoring.md
priority: medium
type: enhancement
ordinal: 365000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some CAS system table columns expose internal names that operators must decipher.

**Example.** An operator must interpret `min_active_build_sequence` and `gc_fenced` when inspecting a mount.

**Goal.** Agree on a stable, understandable schema and document useful queries.

**Details.**
- The original review counted 20 columns in `system.cas_mounts` (`src/Storages/System/StorageSystemContentAddressedMounts.cpp`), `system.cas_gc_log` 29 (`src/Interpreters/ContentAddressedGarbageCollectionLog.cpp`), `system.cas_log` 19 (`src/Interpreters/ContentAddressedLog.cpp`).
  Several names describe internals rather than what an operator reads (`min_active_build_sequence`, `gc_fenced`, `renewal_sequence`, `at_version`).
  The schema is cheaper to change before the first deployment than after.
  The 2026-11-22 study counted 24, 31 and 19 physical columns, respectively.
  Column-level fixes already filed are inputs, not duplicates: CAS-1, CAS-1.1, CAS-1.3, CAS-132, CAS-133, CAS-159.
- Provenance: umbrella-roadmap.md section 3 bullet 'Simplify the system tables'; filed 2026-09-26 (user decision).
  Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A written proposal lists every column of the three tables as keep, rename or drop, with the reason, and the owner approves it
- [x] #2 The approved schema is implemented; the changed log tables rotate on upgrade in the usual system-log way
- [x] #3 Each table has a docs page section with at least two example queries that answer an operator question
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

Identifier trace: the earliest docs mention of `ContentAddressedGarbageCollectionLog` is 2026-06-17 (27eef9df8fc); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-10-14: the planned rename of the `state` / `gc_fenced` columns must account for the new `retired` state (PR C, CAS-388.3).

2026-12-18: PR 3122 (https://github.com/Altinity/ClickHouse/pull/3122, "Type the CAS logs, system tables, request counters and command results") merged into `antalya-26.8` as merge commit `31513db27ac1`. It renames and retypes `system.cas_log`, `system.cas_gc_log`, the CAS system tables (`system.cas_disks`, `system.cas_gc`, `system.cas_pool_members` replace `system.cas_mounts`), the `CAS*` profile events (211 down to 90) with request counts moved to `cas_requests_total`, and the result rows of `SYSTEM CAS GC RUN` / `GC REBUILD` / `DROP POOL MEMBER`. The old-to-new mapping is `docs/en/antalya/cas/operations/migration.md`. Not checked against this task: its acceptance criteria one by one.

2026-12-21: closed. PR 3122 (31513db27ac1) implemented the typed schema; the mapping is in operations/migration.md; docs/en/operations/system-tables/ has pages with example queries for cas_log, cas_gc_log, cas_disks, cas_gc and cas_pool_members (checked at 87a4515908ab). Left from the PR 3122 review, for the review follow-up: stale columns in the queries of operations/debugging.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 StorageSystemContentAddressedMounts.cpp:46-50 still has renewal_sequence, min_active_build_sequence, gc_fenced; the file's column declarations are now more than the 20 the task counts (grep counts 26 make_shared type expressions). Changes: impact:ux; impact:operability. Pointers stale: column counts (20 / 29 / 19) are out of date: cas_mounts has grown. Owner question: Which columns of system.cas_mounts, cas_gc_log and cas_log are kept, renamed or dropped (proposal for owner approval)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–5 d.
Assessment: size M, estimate 3–5 d (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: needs owner decision: Approve a per-column proposal and a release compatibility policy before changing the SQL schemas.
Finding: Physical counts are 24/31/19. GC aliases already exist, and audit at_version records a ref sequence.
Remaining work: Write the keep/rename/drop matrix against today's SQL schema, including aliases and downstream uses. Start by protecting disk/mount identity, runtime versus slot state, retirement status, GC attempt/outcome/phase, audit correlation and configured partition/time keys. Prefer an explicit SQL name such as `ref_sequence` for `at_version` once its consumers and sentinel are checked.
Links: CAS-1 and CAS-1.3 define health semantics, CAS-1.1 already fixes the missing-age distinction, CAS-159 overlaps listing diagnostics, and CAS-388.3 owns the retired-slot meaning.
Owner questions: 1. After reviewing the per-column matrix, should approved renames retain legacy query aliases for one release or be a clean cut? 2. Ship on generation-4 26.8 only, or preserve a common SQL surface with 26.6 as well?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-291
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: System table schemas expose implementation vocabulary (feature).
Exposure: Operators and dashboards.
Fix: 3-5 days.
Effect on this task: No common SQL surface with 26.6; the task continues for 26.8.
---
<!-- COMMENTS:END -->
