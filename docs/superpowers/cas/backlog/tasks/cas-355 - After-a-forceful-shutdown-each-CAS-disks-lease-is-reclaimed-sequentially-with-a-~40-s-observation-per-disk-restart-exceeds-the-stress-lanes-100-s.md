---
id: CAS-355
title: "Avoid serial lease waits after a forced shutdown"
status: To Do
assignee: []
created_date: '2026-10-08 20:51'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:lifecycle'
  - 'area:ci'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:ci'
  - 'theme:ci-stabilization'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
dependencies: []
priority: medium
type: bug
ordinal: 449000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Several CAS disks can make a forced restart exceed its startup budget.

**Example.** In PR #2510 the harness gave up after 100 s while the third mount was waiting.

**Goal.** Keep multi-disk restart within the agreed budget without unsafe lease release.

**Details.**
- On PR #2510 (stress amd_debug cas-s3), the stopped server logged `Will shutdown forcefully` with 6 connections left (17:14:41).
- The restart then waited 40.0 s for `stateless-ca-s3` (17:14:44 to 17:15:24), 40.0 s for `test_1_04292` inside a load job (17:15:26 to 17:16:06), and was still waiting for `test_h6x1p1d9_05054` (17:16:06.858) when the harness gave up at 17:16:34 ("Cannot start clickhouse-server", 10 tries x 10 s). Siblings took about 50 s (#2511, #2513) and about 91 s (#2509). Extends CAS-155, which covers only the startup `DiskSelector` loop; these were lazy mounts inside table loading.
- Shutdown now cancels running merges, mutations, fetches and moves. The current three-disk restart time has not been measured.
- Options: (a) release every pool's lease on the forceful-shutdown path, so the next start sees a clean farewell; (b) observe all disks in parallel, including lazily mounted ones (extends CAS-155); (c) in the stress lane, drop the test-created CAS disks before the final restart, or give `start_server` a budget per CAS disk.
- Not covered: whether `Will shutdown forcefully` skips lease release on every path (inferred from "stale-looking ... pid=6708" lines); the sibling wait counts (inferred from timing).
- Evidence: tmp/lease-series/rca/ci-rca-2513-2510.md (Item 3); PR https://github.com/Altinity/ClickHouse/pull/2510.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A restart after a forceful shutdown with three or more CAS disks holding tables becomes ready within the stress lane's 100 s start budget
- [ ] #2 Lease reclaim cost after a forceful shutdown does not grow linearly with the number of CAS disks
- [ ] #3 The stress lane (cas-s3) no longer fails with Cannot start clickhouse-server on this path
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
PR 15 (fix/antalya-26.6/cas-remove-remount-machine) does not touch startup's per-disk observation; unchanged.

2026-11-13: PR https://github.com/Altinity/ClickHouse/pull/2831 @a3967637843, run 43379266824 (triage tmp/prbundle/wave1/ci2/triage.md): stress arm_release 131829639805: forced shutdown after 24 outstanding connections at 60 s, two test-created CAS disks (05387 pc3a/pc3b) mounted in parallel, 131 s wait against the 110 s budget.

CAS-487 requires a clean farewell to follow a lane drain. Option (a) of this task (release every pool lease on the forceful-shutdown path so the next start sees a clean farewell) would violate that. Options (b) and (c) are not affected.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit feb86da1f4a cuts the per-disk wait after a kill to about 47 s. Not measured with 3 or more CAS disks against the 100 s budget.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: feb86da1f4a (in branch) only changes the default lease to 40 s (ContentAddressedSettings.cpp); task note says not measured with 3+ disks. Changes: none. Links: Option (a) conflicts with CAS-487 (clean farewell must follow a lane drain); extends CAS-155. Would settle it: restart time with 3+ CAS disks after a forceful shutdown measured against the 100 s budget; whether lazy mounts are observed in parallel.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the table-defined disk serialization was fixed by CAS-392, and configured disks and CI readiness remain separate.
Size: M (unchanged). Estimate: 2–3 d qualification.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Put configured-disk parallelism under CAS-155 and keep the three-disk hard-restart readiness qualification here.
Finding: CAS-392 shipped parallel custom opens. Configured opens remain serial, and three-disk readiness at 40 s is unproven.
Remaining work: AC1 is unproven at the new default. AC2 is covered at the custom-disk creator level, and remains open for configured disks and end-to-end loader constraints. AC3 needs a matched CAS-S3 stress run with an actual unclean prior stop. Build on `tests/integration/test_cas_mount_renewal_retry/test.py:620–679` with three real table-bearing disks, clean-stop control, hard kill, synchronous startup, and both configured and table-defined cases.
Links: CAS-392 closed the custom-disk serialization on both lines. CAS-155 owns configured disks. CAS-322 changed the retry allowance, CAS-480 tracks the earlier default regression, and CAS-477 shares measurement and docs.
Owner questions: 1. Should the 100 s gate cover table readiness with three configured and three table-defined disks in separate runs, or only the table-defined stress case with configured startup tracked in CAS-155?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-355
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М13, gate G6: writes survive storage stalls).
What a user meets: Moves inside CAS hold the parts lock (on 26.8: 7 s of waiting instead of 150 s). After a hard restart the disks wait for their leases one after another, about 43 s per disk.
Trigger and evidence: Issue #2772 for the moves.
Workaround today: None recorded.
This task's part: After a forceful shutdown each CAS disk's lease is reclaimed sequentially, about 40 s per disk. Other tasks of the item: CAS-429, CAS-155.
Needs: The work.
---
<!-- COMMENTS:END -->
