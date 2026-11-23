---
id: CAS-437
title: >-
  Serialize IDisk::checkAccess: custom disks created in parallel race on the
  shared probe file
status: Done
assignee: []
created_date: '2026-11-06 15:26'
updated_date: '2026-11-22 22:27'
labels:
  - cas
  - ci
  - bug
  - 'theme:ci-stabilization'
  - 'area:ci'
  - 'risk:low'
  - 'confidence:solid'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
dependencies: []
priority: high
ordinal: 540000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
PR 2805 CI (26.8 port of PR 2573, commit db921437e5e): after a restart in test_filesystem_cache the tables default.test (disk parallel_loading_test) and default.test_size_in_name (disk size_in_name_test), both cache disks over hdd_blob, fail to attach with 'Cannot open file .../disks/hdd_blob/clickhouse_access_check_<server uuid>' / 'Can't unlink file clickhouse_access_check_...' (FILE_DOESNT_EXIST) 'While checking access for disk ...'. Server log 12:15:44.907-45.104: threads 1649/1650/1651 (size_in_name_test, parallel_loading_test, truncated_size_in_name_test) write the same probe name on hdd_blob at once, all read the blob of the last writer, two of the three fail on unlink. PR 2573 moved custom-disk creation out of storage_policies_mutex (so creators of different names run concurrently); IDisk::checkAccess of every disk writes, reads and removes the same file name clickhouse_access_check_<server uuid>. antalya-26.6 carries 2573 since 2026-11-04 too; its CI has no test_cache_file_size_in_name, so the race is latent there. Evidence: tmp/lanes/ci/dl2805_5/access_check_race_12-15-44.log, tmp/lanes/REPORT.md. Fix: a process-wide mutex around the probe in IDisk::checkAccess (IDisk.cpp); config disks are created sequentially by DiskSelector, so it costs nothing on the upstream path. Unit test src/Disks/tests/gtest_disk_access_check.cpp (two ProbeDisk over one directory; max concurrent probes must be 1). Needs the same commit on antalya-26.6 (critical: tables fail to load at startup).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Fix committed on port/antalya-26.8/cas-from-26.6 as 086efc95363 (NOT pushed): static mutex around the probe in IDisk::checkAccess + src/Disks/tests/gtest_disk_access_check.cpp (DiskAccessCheck.ProbesOfDisksOverOneDirectoryDoNotOverlap). TDD: RED max_active=2 before the fix (build/test_access_check_red.log), GREEN after (test_access_check_green.log), 20/20 repeats (test_access_check_repeat.log), gate CAS*: 2904 passed, 0 failed (build/test_cas_gate_access_check.log). Release build only (disk). Open: push to PR 2805; same commit for antalya-26.6 (2573 is merged there since 11-04).

2026-11-06: 26.6 PR opened: https://github.com/Altinity/ClickHouse/pull/2812 (branch fix/antalya-26.6/disk-access-check-mutex @bb9bf738a0c, cherry-pick -x of 086efc95363; unit test 20/20, CAS* gate 2822 passed / 0 failed / 2 disabled). 26.8 fix is on PR 2805 @086efc95363. Open: watch CI of both.

2026-11-06: PR 2812 CI @bb9bf738a0c: unit tests, cas lanes, stress cas lanes green. Reds: integration 3/8, 7/8, 8/8 = mock containers cannot exec /usr/bin/clickhouse (python-bottle image arch, infra); Stress test (amd_asan_ubsan) = Hybrid engine cannot re-attach a table whose engine args use currentDatabase() after restart, Altinity issue 1993, not CAS.

2026-11-07 audit: open PR https://github.com/Altinity/ClickHouse/pull/2812 (antalya-26.6); 26.8 fix rides on https://github.com/Altinity/ClickHouse/pull/2805.

2026-11-12: PR https://github.com/Altinity/ClickHouse/pull/2805 merged into antalya-26.8 as db0431e95cd (head 2f89c5db182, approved by mkmkme). The fix is on the base branch. Close after the first antalya-26.8 run that shows the lane green.

2026-11-12: review of PR 2805 (mkmkme, non-blocking): 086efc95363 on antalya-26.8 is byte-identical to the head of https://github.com/Altinity/ClickHouse/pull/2812 (bb9bf738a0c, still open, review required). If the review of 2812 changes the fix, antalya-26.8 needs the same change as a follow-up PR. Check on merge of 2812: `git diff bb9bf738a0c <merged head> -- src/Disks/IDisk.cpp src/Disks/tests/gtest_disk_access_check.cpp` must be empty, otherwise port the delta.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 src/Disks/IDisk.cpp:252-253 static std::mutex probe_mutex around the probe; commit 086efc95363 is an ancestor of the checked branch. Changes: area set to ci; size unset -> trivial (XS): only verification left; risk set to low; confidence set to solid; impact:availability. Size: XS. Links: Related: PR 2812 (antalya-26.6) must carry the same change; check its merged head per the 2026-11-12 note. Would settle it: Not proven: the antalya-26.6 copy (PR 2812, open per the notes) and a green antalya-26.8 lane run after the fix; the task itself says close after that run.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: 26.8 has the fix and archived green results, while 26.6 still has the same race and lacks the fix.
Size: XS -> S (label updated). Estimate: 1–2 h + CI.
Assessment: size XS -> S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Reduce it to the 26.6 backport and record the 26.8 regression evidence under CAS-450.
Finding: 26.8 has the mutex and green cache restart coverage. The checked 26.6 ref still runs the shared probe without the mutex.
Remaining work: Land the existing two-file patch on 26.6, checking any delta from saved PR 2812 head against 26.8 before closure. Run the existing `DiskAccessCheck.ProbesOfDisksOverOneDirectoryDoNotOverlap` in release and ASan, `CAS*`, and the 26.6 `test_parallel_cache_loading_on_startup`; use the 26.8 cache restart cases as the fuller coverage. Keep the shared-code change at the probe boundary and preserve strict write/read/remove failures.
Links: CAS-436 delivered the 26.8 port in PR 2805. CAS-450 AC6 tracks the linked green 26.8 result. PR 2812 is the 26.6 delivery vehicle. One stabilization commit is appropriate on 26.6.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-437
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: no normal workaround, broad exposure).
Workaround: Restart: the probe collision is a timing race.
Consequences: Tables fail to attach at startup with a probe-file error.
Exposure: Only several differently named cache disks over one backing disk attached in parallel (seen in `test_filesystem_cache`).
Fix: Two-file patch exists (PR 2812, already on 26.8), 1-2 h.
Effect on this task: This task is only the 26.6 backport and has no remaining scope: candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
