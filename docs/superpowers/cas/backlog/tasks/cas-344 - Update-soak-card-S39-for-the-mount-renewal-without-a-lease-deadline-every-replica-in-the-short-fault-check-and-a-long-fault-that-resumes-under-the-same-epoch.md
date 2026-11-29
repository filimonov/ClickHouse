---
id: CAS-344
title: "Check lease faults on every replica in soak card S39"
status: To Do
assignee: []
created_date: '2026-10-02 09:23'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:mounts'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:spec'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies:
  - CAS-298
priority: medium
type: task
ordinal: 437000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The S39 soak test checks only one replica during lease faults.

**Why.** A fault on another replica could escape the test.

**Goal.** Check every replica and separately exercise recovery and peer fencing.

**Details.**
- The S39 same-epoch leg already runs. The older `CASMountLeaseExpired` and `expired_ms` assertions are not in the shipped contract; choose an oracle before restoring them. The old statement that CAS-298 is absent from the stand lineage is stale; the binary identity for the November pass remains unverified. The current integration test is `test_long_mount_put_outage_pauses_under_the_same_epoch`.
- Earlier task title:  Update soak card S39 for the mount renewal without a lease deadline: every replica in the short-fault check, and a long fault that resumes under the same epoch.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- `utils/ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` encodes the behaviour before the mount-renewal change, and it reads only the first node.
- What the card asserts today and what the code does after CAS-298 (branch `fix/antalya-26.6/cas-mount-renewal-no-deadline`):
  - short fault (a renewal retried inside the lease): unchanged, but the profile events, the lifecycle and the renewal outcomes are read from `cl.nodes()[0]` only. Spec test 20 of `docs/superpowers/specs/2026-10-01-cas-mount-renewal-without-lease-deadline-design.md` asks for every replica.
  - long fault (a `PUT` outage longer than the lease): the card expects `CASMountLeaseLost == 1`, a `not_live` period and a remount. After the change the background renewal keeps retrying: the mount shows `lifecycle_reason = 'lease_expired'`, `CASMountLeaseLost` stays 0, no remount happens, the `writer_epoch` is unchanged, `CASMountLeaseExpired` advances by one when a renewal restores the lease, and the `watermark_renew` event carries `expired_ms`. A fence and a remount still follow a GC fence by another member or a definitive answer of the store; if the card wants that path it has to cause it (an outage that only this node sees, long enough for the GC leader on the other node to fence).
- The card cannot be changed before the binary the soak stand runs has the new behaviour: the stand mounts `build/programs/clickhouse` of the worktree that holds `utils/ca-soak`, and that lineage does not have CAS-298 yet. Do both together.
- Integration coverage that exists meanwhile: `tests/integration/test_cas_mount_renewal_retry` (`test_short_put_outage_does_not_fence`, `test_long_put_outage_resumes_under_the_same_epoch`) on one node with GC disabled.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Check events, lifecycle and renewal outcomes on every replica during short faults.
- [ ] #2 During a long fault, check the pause and recovered renewal; verify the writer epoch stays unchanged.
- [ ] #3 Fence an isolated member from a peer and verify remount under a new epoch.
- [ ] #4 Pass the card on a stand whose binary contains CAS-298.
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
2026-10-08: s39/s43 updated for the 9a lifecycle values (master commit 3f5ad504ea3). Leg B (one lease loss and a remount) still needs rewriting to the pause behaviour and a stand run.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task note 2026-10-08: s39/s43 updated only for 9a lifecycle values; leg B (loss and remount) still to rewrite and no stand run recorded; s39 card still references cl.nodes()[0] / lease_expired in 5 places (not resolved per line). Changes: none. Would settle it: whether s39 now reads every replica (AC1) and a stand run on a binary with the no-deadline renewal.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the same-epoch phase already passes on a stand, and the two requested expiry signals are absent from the shipped contract.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Preserve the working pause leg, extend the short check to both replicas, and add a distinct peer-fence phase.
Finding: November S39 passed same-epoch recovery on ch1. Both expiry signals are absent, and peer fencing needs an unaffected route.
Remaining work: Parameterize the mount path and all SQL reads by replica and root ID. Take node-local baselines and exercise at least one consumed, recovered short fault per replica while observing all peers, with positive evidence on each targeted root and hard checks for missing rows or telemetry. Parse one coherent lifecycle/reason/epoch snapshot using TSV with trailing empty fields preserved or JSONEachRow.
Links: CAS-298's runtime prerequisite is present on HEAD and both release refs. S39 also owns CAS-298 AC4. CAS-41/S47 has a killed-peer fence oracle and CAS-150/CAS-162 can reuse the timeline.
Owner questions: 1. Should the rewritten gate use the shipped pause warning, recovered renewal row and unchanged epoch, or should the two older expiry signals be added in separate product work first?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-344
---
<!-- COMMENTS:END -->
