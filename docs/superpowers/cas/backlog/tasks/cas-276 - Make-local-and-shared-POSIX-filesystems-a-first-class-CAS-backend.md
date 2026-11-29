---
id: CAS-276
title: 'Support shared POSIX filesystems for CAS'
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'complexity:epic'
  - 'risk:high'
  - 'touches:protocol'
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
milestone: m-6
dependencies: []
documentation:
  - docs/superpowers/specs/2026-09-08-cas-posix-shared-backend-design.md
priority: medium
type: feature
ordinal: 341000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Several processes cannot safely share a local filesystem CAS pool.

**Example.** Two servers writing the same local or NFS path can race.

**Goal.** Provide a qualified shared filesystem backend.

**Details.**
- Today `object_storage_type = local` routes to `ObjectStorageBackend::Mode::EmulatedSingleProcess`: correct for one process,
racy for several writers on local or NFS storage (put-if-absent is not atomic across processes), and control objects are
rewritten in place with `O_TRUNC`. Roadmap §1 lists "CAS on POSIX-compatible network disks".
The coordinator-free design `docs/superpowers/specs/2026-09-08-cas-posix-shared-backend-design.md` (revision 10) proposes implementing the
full backend contract from `link`/`rename`/`unlink` and replaces `EmulatedSingleProcess` with `Mode::Posix`. It has no
implementation plan, The operator documentation now states that concurrent processes on one local path are unsupported (`docs/en/antalya/cas/operations/debugging.md:399-400`).

- Provenance: BACKLOG/formats-and-storage.md [B26 / B135]; verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Both subtasks are done
- [ ] #2 The emulated-mode defects (`emulated-mutable-atomic-install`, `emu-token-expiry-monotonic`, `local-mountpoint-eisdir`) are closed or retired by `Mode::Posix`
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'B26 / B135')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedMetadataStorage.cpp:748 still selects Mode::EmulatedSingleProcess for local; no Mode::Posix anywhere under ContentAddressed/. Changes: none. Size: XL. Links: children: CAS-276.1, CAS-277, CAS-278, CAS-279 (emulated-mode defects retired or closed by Mode::Posix).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 5–8 weeks after plan.
Assessment: size XL, estimate 5–8 weeks (bucket more), complexity high, risk high, certainty high.
Recommendation: schedule: Fund the backend as staged protocol work after settling the generation-4 integration and filesystem qualification scope in CAS-276.1.
Finding: Local still uses adapter-local tokens. The startup log names NFS. All three emulation defects remain.
Remaining work: 1. Stage a backend implementation with fail-closed mount/layout checks, immutable fsynced files, deterministic successor names, nonreused life-qualified chains, guarded reclamation and defined ambiguous outcomes. Use the contract battery in `src/Disks/tests/gtest_cas_backend_contract.cpp:23–203`; add `CASPosixBackend`, `CASPosixIntent`, `CASPosixLife`, `CASPosixLostReply`, `CASPosixProbe` and power-loss tests.
Links: CAS-276.1 first, CAS-276.2 independent. CAS-277 and CAS-278 can retire when emulated mode is removed. CAS-279 overlaps for local and retains a separate RustFS check. The warning alone fits stabilization.
Owner questions: 1. Confirm first release support: local ext4/xfs plus NFSv3/v4, or also qualify CephFS/Lustre before release? 2. Can existing local pools be rebuilt offline as revision 10 assumes, or do operators need a supported conversion?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-276
---
<!-- COMMENTS:END -->
