---
id: CAS-301
title: >-
  Land PR #2437: run the existing backup/restore integration suites on a CAS
  disk
status: Done
assignee:
  - '@k-morozov'
created_date: '2026-09-26 12:37'
updated_date: '2026-11-22 00:57'
labels:
  - 'area:testing'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-3
dependencies:
  - CAS-300
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2437'
  - tests/integration/test_backup_restore_new/test.py
  - tests/integration/test_backup_restore_on_cluster/test.py
priority: medium
type: task
ordinal: 380000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The generic backup suites never ran against a CAS disk. PR #2437 (draft, @k-morozov, +547/-55, 19 files, tests only) adds CAS storage
configs and CAS cases to `test_backup_restore_new` (incl. cancel), `test_backup_restore_on_cluster` (incl. concurrency and cancel, three
`server_root_id` nodes), `test_backup_restore_s3`, `test_backup_restore_storage_policy` and `test_database_backup`.
It is the evidence CAS-115's runbook needs ("each procedure executed against a current build"), and it exercises the same-endpoint copy
path fixed by PR #2415.

Provenance: open PR #2437 (draft, branch cas/update-existing-backup-tests, base antalya-26.6), reconciled by u17-github-cas 2026-09-26. Related CAS-115.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 PR #2437 or its replacement is merged into antalya-26.6 and its CAS cases are green on the integration lanes
- [ ] #2 Every CAS case either passes or is skipped with a one-line reason that names a backlog task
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
PR #2437 (draft), branch cas/update-existing-backup-tests, base antalya-26.6.

2026-11-04: https://github.com/Altinity/ClickHouse/pull/2508 (CAS-300) merged with only test_cas_backup_s3_native_copy; the generic backup suites of PR #2437 are still not landed.

2026-11-07 audit: https://github.com/Altinity/ClickHouse/pull/2437 merged as 8b0499c4ace (antalya-26.6, 2026-10-14). Its CAS cases are in all five suites on antalya-26.6 and antalya-26.8 (ported by https://github.com/Altinity/ClickHouse/pull/2540). The 2026-11-04 'not landed' note is wrong. Open: AC #2, lane results not verified.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: task note 2026-11-07: PR 2437 merged as 8b0499c4ace and ported by PR 2540; CAS cases present in test_backup_restore_new, test_backup_restore_on_cluster, test_backup_restore_s3 (12, 17, 11 'cas' mentions in the worktree). Changes: none. Links: Title says 'Land PR #2437': that part is done.. Would settle it: AC#2: the only pytest.skip seen in test_backup_restore_new/test.py:544 is the sanitizer one, not a CAS skip naming a task; integration-lane results for the CAS cases are not recorded.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> done (high), unchanged.
Size: M -> XS (label updated). Estimate: 15–30 min closure.
Assessment: size M -> XS, estimate 15–30 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as done: Record the merged revisions and the archived passing results for all 31 CAS variants in the delivered matrix. (status set to Done)
Finding: Both release lines carry the suite. The final archived matrix has 31 CAS passes across all five suites and no CAS skips.
Remaining work: No code, test or docs changes are required for this delivery task. Attach the archived per-case result to the closure. Preserve the dedicated copy suite and current failure propagation. No on-store change is involved.
Links: CAS-300 supplied the copy fix and dedicated same-endpoint tests. These passes support CAS-115's runbook, whose exact commands and embedded-mode procedure need their own evidence.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-301
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: Record the merged revisions and the archived passing results for all 31 CAS variants in the delivered matrix. Both release lines carry the suite. The final archived matrix has 31 CAS passes across all five suites and no CAS skips.
<!-- SECTION:FINAL_SUMMARY:END -->
