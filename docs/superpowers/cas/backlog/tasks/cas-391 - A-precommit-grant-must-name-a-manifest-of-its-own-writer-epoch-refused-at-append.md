---
id: CAS-391
title: Refuse a precommit grant from an older writer epoch
status: To Do
assignee: []
created_date: '2026-10-14 17:25'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:writer'
  - 'origin:review'
  - 'confidence:plausible'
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
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1w'
  - '26.6:out-by-freeze'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: high
type: bug
ordinal: 489000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A remount can let a new writer grant a reference to an older writer's manifest. Garbage collection may then delete data still owned by a part.

**Example.** A transaction starts in epoch 3. A remount advances to epoch 4 before its precommit append, which may grant the epoch-3 manifest.

**Goal.** Reject a new grant unless its manifest belongs to the append's writer epoch. Audit existing history for violations.

**Details.** The following is the original review and proposed fix; line numbers are historical.

**A precommit grant must name a manifest of the transaction's own writer epoch; refuse it at append otherwise.** Found by the codex review of the CAS-358 spec (`tmp/cas358/codex_spec_review_6.md`, finding 2).

**Defect mechanism.**

`PartWriteTxn::precommitAdd` checks the live epoch in `requireAlive` (`Pool/CasPartWriteTxn.cpp:186`), then `appendRefOps` captures the ref-table runtime later (`Pool/CasRefLedger.cpp:2050`, `acquireMutableRefTableRuntime`). A self-remount between the two (`Pool/CasPool.cpp:1504`, epoch bump, recovery cancel, table quiesce) does not invalidate a call that has not captured a runtime yet. The append then mints an epoch-4 transaction whose `AddPrecommit` names an epoch-3 manifest. `applyOwnerTransition` (`Pool/CasRefProtocol.cpp:245`) checks owner uniqueness only.

Consequences: the orphan sweep's rule (1) (`manifestDeletionPremise`, "grants do not cross epochs, so a sealed cursor in a higher epoch proves every grant of the build is folded") and the mount-lease floor (`prefixEligibleUnder`: an older epoch is retired) both assume the invariant. Under the schedule above the sweep deletes an owned body whose `+1` is above the fold cursor. In the TLA model grant identity is constrained by `OpIssue` (`CaGcRootLocalPartManifestCore.tla:237`); `AdmissionBound` (`:1081`) is a different contract (requests admitted under an epoch end before GC retires it, enforced by request deadlines, `Pool/CasMountRuntime.cpp:138-150`) and is not what this check establishes.

**Proposed fix.**

One comparison at append, in `appendRefOpsOnRuntime` or in the precommit closure: `new_binding.manifest_ref.epoch == runtime writer epoch` for `AddPrecommit`, else `throwCasWriteRetryLater` (the build restarts under the live epoch, as `requireAlive` already does). `Promote` and removals are exempt: they move or end an existing binding. Replay (`trusted` apply) is unchanged; a durable log that already violates this is detected by fsck, not refused at load.

**Related work.**

- CAS-358 stage 2 depends on it (spec `docs/superpowers/specs/2026-10-14-cas-orphan-sweep-cadence-and-snapshot-view-design.md`, §4.2).
- CAS-36, CAS-362, CAS-363: the other prerequisites of the floor and epoch proofs.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 appendRefOpsOnRuntime (or the precommit closure) refuses an AddPrecommit whose manifest_ref.epoch differs from the runtime's writer epoch with retry-later; Promote and removals unaffected
- [ ] #2 gtest: precommitAdd paused after requireAlive (test hook), self-remount to the next epoch, resume: append refused, no AddPrecommit of the older epoch in the log, build restarts under the live epoch
- [ ] #3 gtest: trusted replay of a log containing such a grant still loads. `cas-fsck` gains the check: for every catalog life it walks the authoritative tail from the snapshot base (or genesis) through `committed_through`, counts `AddPrecommit` records whose `manifest_ref.epoch` differs from the transaction epoch, reports them per life with their positions relative to the current `P`, and the count is a hard finding (part of `clean`); the report also carries `partial`, `unchecked` and `chain_broken` so an incomplete audit is distinguishable from a clean one (CAS-358 spec §4.6 (c))
- [ ] #4 CaGcRootLocalPartManifestCore: the grant-epoch invariant (OpIssue) documented as enforced by this check; AdmissionBound left as its own assumption
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasPartWriteTxn.cpp:742-845 precommitAdd and its append closure carry no comparison of the manifest's writer epoch with the runtime's (only requireAlive at the top, :238 message); Tools/CasFsck.cpp has no AddPrecommit epoch check. Changes: confidence set to plausible; impact:data-loss; type unset -> bug: an AddPrecommit of an older epoch can be minted after a self-remount; no type was set. Pointers stale: CasPartWriteTxn.cpp:186 now :238 area; CasRefLedger.cpp:2050, CasPool.cpp:1504, CasRefProtocol.cpp:245 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: low -> M (label updated). Estimate: 3–4 d.
Assessment: size low -> M, estimate 3–4 d (bucket 1w), complexity medium, risk medium -> high, certainty high.
Recommendation: do now: Land the fresh-grant check with the remount regression, and finish the history audit before enabling CAS-358 stage 2.
Finding: Fresh append capture can grant an old manifest. Fsck must audit generation-3 tails past the legacy frontier.
Remaining work: For AC1 validate only actual `AddPrecommit` shapes in the append lane's per-item validation before accepting ops into the batch (`Pool/CasRefLedger.cpp:3699–3769`). Compare against the next slot's `writer_epoch`, from the same chain rule as real allocation (`Pool/CasRefProtocol.cpp:157–163`, `Pool/CasRefLedger.h:1117–1120`). Refuse that item retryably.
Links: Share the remount test and pre-birth validation with CAS-379. CAS-391 unblocks CAS-358 stage 2 alongside the CAS-36 floor ordering and CAS-362/363 epoch prerequisites. Those two epoch fixes are recorded delivered by PR 2567 in their tasks.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-391
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: None.
Consequences: The orphan sweep can delete a body owned by a part (data loss).
Exposure: Needs a self-remount between the build check and the append-runtime choice: a rare race.
Fix: Not written; 3-4 working days including a history audit.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н1, gate G1: no silent wrong result or data loss).
What a user meets: A self-remount between the build check and the journal write: the grant refers to a manifest of an old epoch and the orphan sweeper deletes the body of a live part. Remounts under stalls are frequent (BLOCKER Б7).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: A precommit grant must name a manifest of its own writer epoch, refused at append; the gtest and the fix are 3-4 d.
Needs: An experiment: a gtest that stops the build after the check, triggers the remount and runs the orphan sweeper; the body must survive (3-4 d with the fix).
---
<!-- COMMENTS:END -->
