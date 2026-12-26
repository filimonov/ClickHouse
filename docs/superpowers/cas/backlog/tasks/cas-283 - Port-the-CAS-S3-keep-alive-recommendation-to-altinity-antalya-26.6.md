---
id: CAS-283
title: Apply CAS S3 keep-alive settings to test configurations
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:issue'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-0
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2243'
  - docs/en/antalya/cas/configuration.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: low
type: chore
ordinal: 350000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Some CAS S3 test disk definitions omit the recommended connection settings.

**Why.** The 2026-11-22 review found seven such blocks on 26.6.

**Goal.** Apply the recommendation to the remaining in-scope test configurations.

**Details.**
- `05e7fc2bdee` (cas-gc-rebuild) recommends `http_keep_alive_timeout = 30` and `http_keep_alive_max_requests = 10000` on every CAS S3 disk: in `docs/en/antalya/cas/configuration.md`, in the stateless-lane CAS storage policy and in every `test_cas_*` disk config. The historical port reached `altinity/antalya-26.6` by another route. The 2026-11-22 review found seven missing test disk blocks in six XML files; the freeze dropped the 26.6 half. Recheck 26.8, including its database-backup fixture.
With the generic S3 default of 100 requests per connection, a connection is torn down every ~100 CAS requests and its port cycles through `TIME_WAIT`; under sustained load that exhausts ephemeral ports and starves the mount-lease renewal (commit message of `05e7fc2bdee`, issue #2243). Audit F27 measured one new TLS connection per ~98 requests, 109k per day, on the otel.demo stand.
The recommendation is operator config, not a code default; CAS-74 decides whether it becomes one.

- Provenance: BACKLOG.md#inbox [cas-keep-alive-recommendation-backport], queued by the u11-specs-c grooming unit; verified 2026-09-26: `05e7fc2bdee` is not an ancestor of altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Confirm the remaining in-scope S3 CAS test disks use the recommendation from `05e7fc2bdee`.
- [ ] #2 Each in-scope S3 CAS test disk sets both keep-alive settings.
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

Identifier trace: the earliest docs mention of `test_cas_*` is 2026-06-16 (518d2a1e67d); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Docs and the main configs carry the pair: `docs/en/antalya/cas/tuning.md` rows `http_keep_alive_timeout` / `http_keep_alive_max_requests`; `tests/config/config.d/cas_s3_storage_policy_for_merge_tree_by_default.xml` (3 hits); 51 of 67 CAS disk blocks in `tests/` and `utils/` (parsed XML). 16 S3 CAS disk blocks set neither key. Left: Add the pair to 16 blocks in 12 files, or record why a block is out of scope (read-only disks). Files: `test_backup_restore_new/configs/cas_storage.xml`, `test_backup_restore_on_cluster/configs/cas_storage.xml`, `test_backup_restore_storage_policy/configs/storage_config.xml`, `test_cas_encrypted_disk/configs/storage.xml`, `test_cas_janitor_drain/configs/storage_conf.xml` (3 disks), `test_cas_log_early_rows/configs/storage_conf.xml`, `test_cas_replicated_relink/configs/storage_conf_other_pool.xml` (2), `test_cas_request_window/configs/cut_ro_disks.xml` (2), `test_cas_s3/configs/storage_conf.xml` (`disk_cas_s3_requests`, `disk_cas_s3_blob_lost`), `test_database_backup/configs/backups.xml`, `.../backups_local_metadata.xml`. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (`e699d9a592c7`). All S3 CAS disks in the test configs have both settings. The inline disk of `test_cas_encrypted_disk` is left out: the server refuses that `CREATE TABLE`, so the disk serves no data. Set Done after merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: git grep on altinity/antalya-26.6: docs/en/antalya/cas/configuration.md mentions http_keep_alive_max_requests 5 times, and 19 files under tests/integration/test_cas_*/configs/tests/config set it; 05e7fc2bdee itself is not an ancestor, so it arrived by another route. Changes: none. Links: CAS-74 decides whether the recommendation becomes a code default. Would settle it: that every S3-backed CAS disk definition (including the stateless-lane CAS storage policy) on altinity/antalya-26.6 sets both http_keep_alive_timeout and http_keep_alive_max_requests (AC2); the grep ….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the historical port shipped, but seven current 26.6 test disk definitions omit both settings.
Size: S (unchanged). Estimate: 2–4 h.
Assessment: size S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the shipped port and retitle the remainder to cover CAS S3 test configs added without the recommended pair.
Finding: The port and stateless lane shipped. Seven 26.6 CAS S3 XML disk blocks still omit both settings.
Remaining work: Add the pair on the seven CAS S3 disk blocks in six 26.6 XML files and the corresponding blocks on 26.8, including its extra database-backup fixture. Recheck effective includes, then run the edited integration modules and existing `test_cas_s3` acceptance case in the applicable release/ASan lanes. No new behavioral test or operator doc is needed.
Links: CAS-74 follows issue #2243 with an effective-config and non-loopback A/B study. CAS-297 tracks operator defaults. No blocking dependency. Config-only stabilization commit candidate, with a separately applicable 26.6 backport.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-283
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: Set the keep-alive pair in the disk config.
Consequences: A config recommendation is missing from 26.6 test configs and docs.
Exposure: S3-backed CAS disks.
Fix: Config-only, 2-4 h.
Effect on this task: The 26.6 half is dropped; the remaining test-config work continues for 26.8.
---
<!-- COMMENTS:END -->
