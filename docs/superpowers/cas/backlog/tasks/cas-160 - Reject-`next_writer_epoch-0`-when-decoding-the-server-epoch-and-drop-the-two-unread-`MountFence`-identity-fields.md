---
id: CAS-160
title: Remove unused `MountFence` identity fields
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:mounts'
  - 'area:formats'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasServerRootFormats.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.h
priority: low
type: chore
ordinal: 206000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reject zero server epochs on decode and remove unused `MountFence` identity fields.

**Why.** Rejecting invalid data closer to its source helps diagnostics. Removing unread fields makes the code easier to understand; neither change fixes a demonstrated live defect.

**Goal.** Keep the decode guard and remove or justify unread fence fields.

**Details.**
- `decodeServerEpoch` (`CA/Formats/CasServerRootFormats.cpp:111-136`) used to accept `next_writer_epoch = 0` on the present path. It now rejects zero at `Formats/CasServerRootFormats.cpp:148`. The absent path is clamped in `allocateWriterEpoch`.
- No writer produces zero. The first ref or manifest encode would throw `CORRUPTED_DATA`. Decode-time rejection matches `CasDecommission`'s precondition and is not a format change under decision-4.
- `MountFence::server_uuid` and `writer_epoch` (`CA/Pool/CasMountRuntime.h:127-135`; now `:138-139`) are assigned in `armMountFence` (`CasMountRuntime.cpp:172-173`). The original review found no reads. Durable identity is enforced by `liveWriterEpoch`; remove the fields or mark them diagnostic after checking current uses.
- Provenance: `BACKLOG/mounts-and-lifecycle.md#server-epoch-zero-and-dead-fence-identity`. Verified 2026-09-26 against `b1c34d03479` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`). Update 2026-11-21: AC1 is implemented; AC2 remains.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decoding a server-epoch body with zero throws `CORRUPTED_DATA`, covered by a unit test
- [ ] #2 `MountFence` carries no unread fields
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
First recorded: 2026-08-21 (5e6e8a16e82, by 'server-epoch-zero-and-dead-fence-identity')

2026-10-08: `next_writer_epoch = 0` is rejected in https://github.com/Altinity/ClickHouse/pull/2512; the two unread fields are not touched (format frozen).

AC #2: PR 15 (fix/antalya-26.6/cas-remove-remount-machine, c6f42bdaa32) deleted `MountFence::server_uuid`/`writer_epoch` and `fencedIdentity`; `armMountFence` takes the deadline only.

2026-11-07 audit: AC #1 merged in https://github.com/Altinity/ClickHouse/pull/2512 (2a034cdb374). AC #2 unchecked: MountFence still has server_uuid and writer_epoch on antalya-26.6 (ae6e7493aba) and antalya-26.8 (92d84fc434c); the removal is on an unpushed branch.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (b5186035d53b). Both criteria are met. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: AC2 open: CasMountRuntime.h:136-139 MountFence still has server_uuid and writer_epoch; AC1 is in code: CasServerRootFormats.cpp:148 rejects next_writer_epoch == 0 (test not checked). Changes: description: Update paragraph appended. Pointers stale: CasMountRuntime.h:127-135 is now :136-144; decodeServerEpoch now has the zero check at :148. Would settle it: unit test for AC1 not checked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–2.5 h.
Assessment: size XS -> S, estimate 1.5–2.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Close the covered decoder criterion and port the deadline-only fence interface as a mechanical cleanup.
Finding: Zero rejection and its direct test shipped on both lines. Two write-only fence fields and their arm arguments remain.
Remaining work: Remove the two fields and assignments. Change `CasMountRuntime::armMountFence` and the `Pool` forwarding interface to accept only the boot deadline. Adjust initial mount and remount at `Pool/CasPool.cpp:1061–1067,1773–1783`, the shared helper at `src/Disks/tests/cas_test_helpers.h:2866–2868` and direct callers in `gtest_cas_mount_runtime.cpp`, `gtest_cas_fence_generation.cpp`, `gtest_cas_pool.cpp` and `gtest_cas_ref_wedge_every_attempt.cpp`.
Links: No prerequisite or blocker. AC1 shipped through #2512. The remaining change touches the same arming seam as CAS-381, which addresses terminal FORGET ordering and is a separate behavioral change. AC2 is suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-160
---
<!-- COMMENTS:END -->
