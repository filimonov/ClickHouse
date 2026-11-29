---
id: CAS-179
title: "Withhold a clean farewell while snapshot writes are unsettled"
status: To Do
assignee: []
created_date: '2026-08-24'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'area:mounts'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'origin:review'
  - 'origin:noclock-audit'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
references:
  - R/Pool/CasRefLedger.cpp
  - R/Pool/CasPool.cpp
  - src/Disks/tests/gtest_cas_detached_work.cpp
priority: medium
type: bug
ordinal: 236000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A server can mark its mount clean while a snapshot write is still in flight.

**Example.** During `FORGET`, a parked publisher can outlive the clean farewell.

**Goal.** Drain snapshot publishers within the shutdown budget and withhold the farewell if a write may still land.

**Details.**
- The clean farewell certifies that no in-flight conditional write of this incarnation can land after it (comment at `R/Pool/CasPool.cpp:1011-1017`). `drainRefLanesForShutdown` (`R/Pool/CasRefLedger.cpp:1979-2037`) waits only on `pending` and `leader_active`, never on `pending_snapshot_publishes`, and a publisher writes a snapshot and `_ckpt`. `~Pool` (`CasPool.cpp:1026`) and the FORGET path (`:1181-1190`) earn the farewell from that drain alone.
- The storage teardown drains detached work first, but proceeds on timeout (`R/ContentAddressedMetadataStorage.cpp:1018-1026`), and FORGET does not drain it at all.
- The old lifetime hazard (a detached publisher as the last `Pool` owner) is fixed by `e69b4d3c26f`; this is what remains.
- The wait to transplant exists twice in the same file (`:1838`, `:4319`); bound it by the same `wait_budget_ms`.
- Provenance: BACKLOG/ref-protocol.md#shutdown-drain-misses-snapshot-publishes (opus review NV-9), rewritten after e69b4d3c26f.
- Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A drain with a publish in flight returns not-drained until the publish settles or the budget expires (gtest)
- [ ] #2 An expired budget with a publish in flight writes no clean farewell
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
First recorded: 2026-08-24 (45efac389eb, by 'shutdown-drain-misses-snapshot-publishes')

PR 15 (fix/antalya-26.6/cas-remove-remount-machine) keeps `quiesceRefTablesForReacquire` (renamed): the reacquire's `CloseOldEpoch` calls it and quiescence stays unbounded. The bound remains open.

2026-10-12 noclock audit (docs/superpowers/cas/2026-10-12-late-request-audit/objects/mount.md M7): the clean farewell is a death certificate for instant reclaim, but drain completeness is not proven for plain-object, catalog and blob requests that timed out locally and may still land. Withhold the farewell while any request is unresolved (~60 lines); that turns M7 into the observed-reclaim case with ~22 s slack.

Wave 2 (docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-misc.md finding 3, verified): a timed-out snapshot/checkpoint publish returns unresolved, the task count reaches zero, drain permits the farewell, the request lands afterwards; `NoLandingAfterFarewell` is unsupported. Conditional checkpoint rules limit the damage.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:2173 drainRefLanesForShutdown waits on pending and leader_active only (no pending_snapshot_publishes); callers CasPool.cpp:1225 and :1380 still earn the farewell from that drain. Changes: impact:data-loss. Pointers stale: CasRefLedger.cpp:1979-2037 now ~:2173; CasPool.cpp:1026/:1181-1190 now ~:1225/:1380; the unbounded publish wait at :2030-2038 is the reacquire quiesce, not the shutdown drain.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 days.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity high, risk medium -> high, certainty high.
Recommendation: do now: Give snapshot publication a bounded shutdown drain and withhold the clean marker when a sent snapshot write can still land.
Finding: FORGET can stamp a farewell with a publisher parked. Even after local settlement an ambiguous snapshot PUT can still land.
Remaining work: Adapt off-line patch `f6caf30fde2` and its two `CASFarewellRules` tests. Close snapshot admission and count active publishers together under a shutdown gate, including a dispatch reservation and settlement handoff. Prefer a ledger-wide count across runtime replacement, with a common guard for explicit publishes if the entry point is retained.
Links: `f6caf30fde2` is a reusable local-drain patch absent from HEAD and both release refs. CAS-52 overlaps teardown diagnostics, CAS-381 overlaps FORGET/remount admission, and CAS-454 owns late catalog mutation.
Owner questions: 1. Should this release withhold the farewell for unresolved snapshot writes only, or put the broader plain-object/catalog/blob blocker into the same stabilization effort? Prefer the snapshot change first.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-179
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н3, gate G1: no silent wrong result or data loss).
What a user meets: A clean farewell at shutdown while a snapshot write is in flight; `FORGET` against a remount; a build after a cancel.
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Earns the clean mount farewell only when no snapshot publish is in flight; it supplies the delayed-store tests. Other tasks of the item: CAS-389, CAS-381, CAS-379.
Needs: An experiment: tests with a delayed store (from CAS-179) where the snapshot write arrives after the farewell.
---
<!-- COMMENTS:END -->
