---
id: CAS-32
title: Provide a safe repair path for damaged CAS checkpoints
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:fsck'
  - 'area:gc'
  - 'risk:high'
  - 'touches:protocol'
  - 'needs:decision'
  - 'origin:review'
  - 'confidence:contested'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G2'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - CA/Pool/CasRefCkpt.h
  - CA/Tools/CasFsck.cpp
priority: medium
type: feature
ordinal: 39000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A damaged checkpoint can block namespace recovery and prevent garbage collection from reclaiming data.

**Example.** The stuck-removal warning says `restore the exact object or recreate the pool`.

**Goal.** Choose and document a safe repair path that preserves data.

**Details.**
- The warning at `Gc/CasGc.cpp:274-292` applies specifically to an unreadable ref-log body, not every damaged checkpoint. Recovery may require a trusted same-life checkpoint because GC can prune earlier history; reconstruction without backup is not established.
- Historical context (corrected above where needed): For an unreadable ref-log body, the stuck-removal warning gives this remedy: "restore the exact object or recreate the pool"
(`stuckRemovalWarning`, `CA/Gc/CasGc.cpp:162-185`). The former `publishCkpt` path failed on an undecodable checkpoint, so the namespace
could not heal itself, and with the pool-wide suppression (see the halted-reclamation task) the whole pool stops reclaiming.
Candidates: `SYSTEM CAS FSCK` / `cas-fsck --repair` that rebuilds the checkpoint from the stream, or a
recreate-on-undecodable arm in the writer. Protocol-adjacent: owner decision on which one.

Provenance: BACKLOG/gc.md#ckpt-damage-no-repair-path part (b); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The owner picks the repair mechanism
- [ ] #2 A test corrupts one `_ckpt` and shows the chosen repair returns the namespace to normal folding without data loss
- [ ] #3 The runbook names the repair step instead of pool recreation
- [ ] #4 If fsck repair is chosen, repair of a damaged `_ckpt` publishes a checkpoint equal to the one recovery derives, through the normal conditional write
- [ ] #5 If fsck repair is chosen, repair refuses blob bodies, ref-log records and `_pool_meta` with a message that says restore from backup
- [ ] #6 If fsck repair is chosen, after repair GC stops holding the namespace and the next round reclaims normally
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
Merged from operability-and-introspection.md #damaged-object-repair (fsck-repair-derived-objects): a `_ckpt` is a derived accelerator over the durable ref log, so it is reconstructible by the recovery walk the writer already has (`recoverRefTableDetailed`, the recovery-epoch seal); one candidate is `cas-fsck --repair` re-deriving the object and publishing it through the ordinary CAS write path with no new object kinds and no protocol change, refusing loudly for non-derivable objects (blob body, committed ref-log record, `_pool_meta` = restore-from-backup cases). Framing conflict with this task's "protocol-adjacent, owner decision" view is why the task is confidence:contested.

Clarification (post-import review): AC #1 (the owner picks the mechanism) governs; AC #4-6 describe the fsck --repair candidate merged from operability-and-introspection.md and apply only if that mechanism is the one chosen.

CAS-56 (diagnose, repair and runbook for a damaged CAS object) and its runbook subtask CAS-56.4 depend on this task.

First recorded: 2026-07-29 (3815235b015, by 'CKPT-DAMAGE-NO-REPAIR-PATH')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 fsck repair is only --fix legacy-markers (CommandFsck.cpp:43, CasFsck.h:319); no _ckpt rebuild exists. Changes: none. Links: CAS-56.4 and CAS-56 depend on this.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 5–8 working days.
Assessment: size M -> L, estimate 5–8 working days (bucket 2w), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Start with explicit offline restoration of a proven checkpoint for the same life and require independent authority before promising reconstruction without a backup.
Finding: GC can prune genesis and older bases. Current recovery needs the checkpoint pointer, so tool repair requires trusted authority.
Remaining work: Rewrite ACs #2 and #4 around an explicit offline restore if the owner accepts that scope. Target one exact namespace life and require trusted bytes or a trusted authority record for the last adopted checkpoint from a compatible storage cut. Validate generation, life epoch, base and predecessor witness, exact replay and the retained GC cursor's authority before writing.
Links: Unblocks CAS-56 and CAS-56.4. Coordinate diagnosis with CAS-56.1 and keep CAS-31's pool-wide liveness design independent. No stabilization-commit candidate.
Owner questions: 1. Is the first supported mechanism offline restore of a proven same-life checkpoint, or must it reconstruct without any trusted checkpoint backup? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-32
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: Restore from a consistent backup.
Consequences: A corrupt checkpoint blocks recovery and can suppress destructive GC.
Exposure: Needs checkpoint corruption.
Fix: A new offline restore feature, 5-8 working days.
Effect on this task: No 26.6 work; the feature continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б2, gate G2: no GC state that cannot be repaired).
What a user meets: GC stops on a damaged bookkeeping record and nothing repairs it: the docs say for 7 failure classes (`GC bookkeeping is corrupt`) "No repair for these refusals is available in this build", and the only advice is to recreate the pool. `cas-gc-rebuild` itself refuses with `another GC leader holds the lease` even when the leader is stopped, and on any pool where GC ever ran after `cas-migrate-pool`, that is on every pool upgraded from 26.6.
Trigger and evidence: Observed: the rebuild refusal on a migrated pool (LEDGER 2026-11-19 17:24); issue #2659 twice on 26.6.4 (leak of `stale_edge` blobs, fixed only by rebuild). Corrupt bookkeeping has not been observed at users. In July one unreadable `_ckpt` stopped deletes pool-wide for 4.6 h with 764k unreachable objects (that cause is fixed).
Workaround today: None; only recreate the pool and move the data.
This task's part: Repair path for an unreadable `_ckpt` or ref-log body: today one such object of one table stops deletes across the whole pool. Other tasks of the item: CAS-506, CAS-498, CAS-141, CAS-31.
Needs: Owner decision: restore from a verified copy offline, or reconstruct.
---
<!-- COMMENTS:END -->
