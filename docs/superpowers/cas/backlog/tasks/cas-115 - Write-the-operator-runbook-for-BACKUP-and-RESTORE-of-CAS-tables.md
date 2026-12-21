---
id: CAS-115
title: Complete and verify the CAS backup and restore runbook
status: In Progress
assignee:
  - '@k-morozov'
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'ga-20261122:major'
milestone: m-3
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2415'
  - 'https://github.com/Altinity/ClickHouse/pull/2437'
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: medium
type: docs
ordinal: 153000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The backup page lacks a complete verified procedure for every supported restore path.

**Example.** An operator cannot find a `clickhouse-backup` embedded-mode recipe on the page.

**Goal.** Provide executable backup and restore procedures tested on a current build.

**Details.**

- Basic `BACKUP`/`RESTORE` works on CAS (server-side copy fix PR #2415, tests PR #2437) and `clickhouse-backup` embedded mode
is verified (roadmap §1), but the former claim that `docs/en/antalya/cas/` had no backup page is stale: `operations/backup.md` now exists. Earlier, operations held only debugging, migration, monitoring and troubleshooting, and `roadmap.md:94` describes the unimplemented snapshot/mirror design. The feature cannot be
called operationally supported without it.

- Provenance: BACKLOG/operability-and-introspection.md#b198-backup-restore-runbook ([B198]); verified 2026-09-26 against dd0ed2f263a.

- Update 2026-11-21: The page now exists as operations/backup.md. Remaining: clickhouse-backup embedded mode is not covered there, and AC #2 (commands copied from a run on a current build) is unproven.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A page under `docs/en/antalya/cas/operations/` covers `BACKUP`/`RESTORE` to S3 and to a disk, `clickhouse-backup` embedded mode, and restore onto a CAS and a non-CAS policy
- [ ] #2 Each procedure on the page was executed against a current build and the commands are copied from that run
- [ ] #3 The page states what is not supported yet (snapshot, mirror, CAS-to-CAS remote backup)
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
First recorded: 2026-09-26 (4afa7f68ee1, by 'b198-backup-restore-runbook')

PR #2415 (draft), branch cas/backup-native-copy-bug, adds `docs/en/antalya/cas/operations/backup.md` (135 lines) and links it from the CAS index and roadmap. Suite coverage for AC #2 comes from PR #2437 (draft). Both PRs are still open, so the premise 'Basic BACKUP/RESTORE works on CAS' holds only once they merge.

2026-11-04: https://github.com/Altinity/ClickHouse/pull/2508 merged docs/en/antalya/cas/operations/backup.md (BACKUP to S3 on the pool's endpoint, ranged copy, GCS note, what is unsupported). Check AC#1 (clickhouse-backup embedded mode, restore onto a non-CAS policy) and AC#2 (commands copied from a run) against that page before closing.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: `docs/en/antalya/cas/operations/backup.md` (162 lines, rewritten 2026-12-15): `BACKUP` to `S3`/`Disk`/`File`, restore onto any disk, limitations list names snapshot/mirror/CAS destination (AC3 met). Left: AC1: no `clickhouse-backup` embedded mode; no explicit restore-onto-CAS-policy vs plain-policy commands. AC2: no recorded run on a current build. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1 docs/en/antalya/cas/operations/backup.md exists (commits a845af9d496, 95105285fea) with supported/restore/limitations sections; no mention of clickhouse-backup in it. Changes: description: Update paragraph appended. Would settle it: whether each procedure was run against a current build (AC #2) and whether backup to S3 and to a disk both appear.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Complete the published page with executable restore and embedded-mode recipes and attach evidence from a pinned current build.
Finding: SQL S3/disk and policy tests exist. The embedded recipe, explicit restore commands and current-build transcript are open.
Remaining work: Extend `operations/backup.md` with one reproducible Atomic-database workflow on a pinned build. Use separate CAS data and backup prefixes, show the allowlisted non-CAS backup disk, issue SQL backup and restore to/from both S3 and Disk, and demonstrate a restore with explicit CAS and plain policy names. Verify both the chosen policy/disk and the whole data with fingerprints and `CHECK TABLE`.
Links: CAS-300 supplies the copy path, with #2415/#2494 on 26.6 and #2508 on 26.8. CAS-301 supplies the wider policy and destination matrix (#2437 and #2540). CAS-254 shares the disk copy path; native snapshot and mirror work is outside this runbook.
Owner questions: 1. Which `clickhouse-backup` version and remote backend define embedded-mode support for the target release: the deployment-pinned tool and backend, or one maintained release with the documented S3 backend? Prefer the deployment pin when available.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-115
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М12, gate G4: pool is operable and verifiable).
What a user meets: Backup: the guide is not verified on the current build; `BACKUP` of a CAS database on RustFS fails on an empty object (upstream `copyS3File`).
Trigger and evidence: Issue #2760.
Workaround today: None recorded.
This task's part: The operator runbook for `BACKUP` and `RESTORE` of CAS tables; 6-8 h. It is In Progress.
Needs: Just the work.
---
<!-- COMMENTS:END -->
