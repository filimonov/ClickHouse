---
id: CAS-506
title: Make GC rebuild usable on a stopped pool
status: Done
assignee: []
created_date: '2026-11-19 16:24'
updated_date: '2026-12-21 21:00'
labels:
  - 'user-impact:medium'
  - cas
  - gc
  - rebuild
  - lease
  - 'area:gc'
  - 'complexity:large'
  - 'risk:high'
  - 'confidence:solid'
  - 'impact:operability'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G2'
dependencies: []
priority: high
type: feature
ordinal: 611000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot rebuild garbage collection (GC) state after a previous leader held the lease.

**Example.** `cas-gc-rebuild` reports `another GC leader holds the lease` even after the servers stop.

**Goal.** Provide an exclusive offline rebuild and remove the unsafe SQL entry point.

**Details.**
- The owner confirmed on 2026-11-22 that stopped servers and fenced slots provide sufficient exclusivity; PR 2917 merged on 2026-11-23.
- Evidence and scope: Owner decision, 2026-11-19: the GC baseline rebuild makes sense only in exclusive mode inside `clickhouse-disks`; remove `SYSTEM CAS GC REBUILD` from the SQL surface completely, with every reference to it.
- Why.

The rebuild replaces the whole `gc/state`. As a command of a running server it cannot take the lease: `runGcRebuildNow` mints a fresh GC identity per call and `Gc::rebuildBaseline` calls `acquireOrRenewLease(allow_steal=false)` once, so it claims only an absent `gc/state` or the never-held lease; `FORCE` bypasses the health check, not the lease. By the code it answers 'another GC leader holds the lease' on every pool whose GC loop ever held the lease, a running server included (to be shown by an integration test).

The same holds for `clickhouse-disks cas-gc-rebuild` today. In exclusive mode the lease question disappears: no leader exists by construction, no regular round races, and no new precommit appears.
- Scope.
1. `clickhouse-disks cas-gc-rebuild [--force]`: establish exclusivity the way `cas-migrate-pool` does (every server stopped, mount slots fenced), then take the GC lease without observation and rebuild. Decide and state what it does with a precommit of a stopped writer whose manifest is unreadable (today: refuse, CORRUPTED_DATA).
2. Remove from SQL: the parser keyword and AST for `SYSTEM CAS GC REBUILD`, `InterpreterSystemQuery::runContentAddressedGcRebuild`, `ContentAddressedMetadataStorage::runGcRebuildNow` and its serialization with the scheduler / FORGET, the access type `SYSTEM CAS GC REBUILD` (`01271_show_privileges.reference`), the test `05011_cas_gc_rebuild_access.sh`, the mentions in `05016_cas_drop_pool_member_access.sh` and `test_cas_drop_pool_member`.
3.

Every reference: error messages that name the SQL command (the `CORRUPTED_DATA` texts of the GC guard), `docs/en/antalya/cas/architecture/garbage-collection.md` (about lines 301, 716, 847, 1194), `configuration.md` (the list of SYSTEM verbs), `operations/debugging.md`, `operations/migration.md`; point them to the utility.
4. Tests: an integration test that rebuilds a pool WITH GC history (stopped servers) end to end and then starts the servers; the refusal while a server is running.
5. Check before removing: whether the SQL command shipped in released 26.6 builds; if yes, a changelog line (backward incompatible change).
- This also gives the repair path for a baseline that an older rebuild may have undercounted (a live precommit with an unreadable manifest: see `docs/superpowers/specs/2026-11-19-cas-gc-body-delete-zero-proof.md`, section Rebuild).
- Not in PR 2917: a follow-up PR. In PR 2917 only: a test that shows today's refusal and a true sentence in the docs.

Related: CAS-498, CAS-504, CAS-505.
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
From the review of the rebuild refusal (branch work/antalya-26.8/cas-blob-intents, commit aaf36c1eda8): a refused rebuild gives its lease claim back by restoring the never-held value, which sets lease.seq back to 0; the next leader's first round then runs at attempt 1, the attempt the refused rebuild used for its first flush of each shard; if max_gen == snap_generation, putDeterministicArtifact throws CORRUPTED_DATA in that round: fails closed before adoption, at most one round per flush the rebuild made, debris pruned later by pruneSupersededGenerations. Seen only when a namespace reaches the 8,000,000-edge budget. When the lease design is revisited: release without rewinding the sequence.

CORRECTION 2026-11-19 (code read at 8f6a63403b7, not yet tested): the GC lease IS taken over in normal operation: the GC loop steals a lease whose (owner, seq) tuple and gc/hb heartbeat pair stayed frozen across one full observation window between two of its own ticks. The problem is the rebuild command only: runGcRebuildNow mints a fresh random gc_id per invocation and Gc::rebuildBaseline calls acquireOrRenewLease(allow_steal=false) once, so it claims only an absent gc/state or the never-held lease; FORCE bypasses only the health check, not the lease. Consequence to verify by a test: SYSTEM CAS GC REBUILD [FORCE] <disk> and clickhouse-disks cas-gc-rebuild answer 'another GC leader holds the lease' on EVERY pool whose GC loop ever acquired the lease, running server included (the loop's identity differs from the command's). The documented purpose (disaster recovery for a corrupt baseline that makes every round throw CORRUPTED_DATA) is exactly such a pool. No test runs the command end to end: only 05011_cas_gc_rebuild_access.sh (access rights, expects BAD_ARGUMENTS) and unit tests on one Gc instance. Options, revised: (1) on a running server the command runs under the scheduler's stable GC identity when that loop is the leader; (2) for a stopped pool the command observes one window (lease tuple and heartbeat frozen) and then takes over, the loop's own rule, no new time assumption; (3) audit command. First step: an integration test that shows the refusal.

OWNER 2026-11-19, on scope item 5: the SQL command did ship in 26.6, and that does not matter: CAS is experimental, not GA. No compatibility stub, no 'backward incompatible change' changelog line for removing it. Item 5 is closed.

OWNER 2026-11-20: 'Аварийного восстановления GC на пуле с историей нет вовсе - это надо чинить. Но в followup.' Confirmed as a follow-up PR right after PR 2917; evidence: the integration test `test_gc_rebuild_force_on_a_pool_with_gc_history` shows both forms refuse; the GC's corrupt-bookkeeping messages now say that no repair is available in this build.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 adds query-stop handling to the SQL rebuild that this task removes: the two fold-seal catches in `Gc::rebuildBaseline`'s seal reads call `rethrowIfStoppedOwnersFailure`, and `src/Disks/tests/gtest_cas_gc_rebuild.cpp` gains `CASGCRebuild.KilledRebuildIsNotUndecodableSeal` and `CASGCRebuild.KilledRebuildGivesBackClaimedLease`. When the rebuild becomes a `clickhouse-disks` command, retarget those tests to the tool's deadline or delete them. The catches still turn any other read failure into "UNDECODABLE ... recreate the pool"; that defect is filed separately today.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): no longer relevant. Evidence: Premise (offline-only `clickhouse-disks cas-gc-rebuild`, remove the SQL command) reversed by PR 3144: `SYSTEM CAS GC REBUILD [FORCE]` stays and runs as a queued round of the scheduler under its own lease; `cas-gc-rebuild` is removed from `clickhouse-disks`. Left: Nothing of the original scope. Residual: after a restart the command is refused until the scheduler holds the lease (up to two intervals). Closed as not relevant: the plan of this task (remove the SQL command, keep an offline tool) was replaced by PR 3144, where `SYSTEM CAS GC REBUILD [FORCE]` is a queued round of the scheduler under its own lease and `clickhouse-disks cas-gc-rebuild` is gone. What is left of rebuild operability is in CAS-636 and CAS-637.

OWNER 2026-12-21: confirmed. The decision of 2026-11-19 (rebuild only as an offline clickhouse-disks command, remove the SQL command) is replaced: SYSTEM CAS GC REBUILD [FORCE] stays as a SQL command on a running server, no offline command in clickhouse-disks. The task stays closed. The undecodable gc/state case stays in CAS-141.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1: runGcRebuildNow and `CAS GC REBUILD` still appear in ContentAddressedMetadataStorage.{h,cpp}, src/Interpreters/InterpreterSystemQuery.cpp and gtest_cas_gc_rebuild.cpp / gtest_cas_forget.cpp; the SQL command has not been removed. Changes: area set to gc; size unset -> large (L): exclusive utility mode, SQL removal across parser/access/tests/docs, end-to-end integration test; risk set to high; confidence set to solid; impact:operability; impact:availability; type unset -> feature: new exclusive repair command, SQL surface removed. Size: L. Links: Follow-up PR after 2917 (owner 2026-11-20); related CAS-498, CAS-504, CAS-505. Pointers stale: file title (find-why rebuild cannot start) differs from the task title (rebuild only as exclusive clickhouse-disks command); the task body is current.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 7–10 d + CI.
Assessment: size L, estimate 7–10 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: do now: Follow PR 2917 with a dedicated repair PR for stopped pools with GC history and remove the SQL entry point in that change.
Finding: Offline rebuild needs an exclusive claim and retry-safe attempts. A held lease still refuses even after server shutdown.
Remaining work: - Generalize the deferred single-command startup for `cas-gc-rebuild`, with its own supported-generation check and a write-capable backend. Reuse the migration slot/heartbeat checks and maintain exclusive operation through state adoption. Specify the stop and restart interlock, including simultaneous tool runs and local storage's lack of cross-process CAS.
Links: Follow PR 2917 and its CAS-504 live-owner fix and CAS-505 interleaving coverage. Takes the rebuild half of CAS-498, leaving `cas-drop-member` separate. Reframe CAS-141's corrupt-state work around the surviving CLI. Dedicated follow-up PR.
Owner questions: 1. Is a documented operator-controlled stop/interlock with fenced slots and exact rechecks sufficient, or must the tool enforce a pool-wide restart block during repair? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-506
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: Audit the pool and restore lost bodies.
Consequences: A historical rebuild could undercount live edges; the repair tool cannot take over the old GC lease.
Exposure: Only stopped pools with an old rebuild in their history; an operator tool.
Fix: A new repair feature, 7-10 working days.
Effect on this task: No 26.6 work (the owner already closed the 26.6 compatibility question); the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б2, gate G2: no GC state that cannot be repaired).
What a user meets: GC stops on a damaged bookkeeping record and nothing repairs it: the docs say for 7 failure classes (`GC bookkeeping is corrupt`) "No repair for these refusals is available in this build", and the only advice is to recreate the pool. `cas-gc-rebuild` itself refuses with `another GC leader holds the lease` even when the leader is stopped, and on any pool where GC ever ran after `cas-migrate-pool`, that is on every pool upgraded from 26.6.
Trigger and evidence: Observed: the rebuild refusal on a migrated pool (LEDGER 2026-11-19 17:24); issue #2659 twice on 26.6.4 (leak of `stale_edge` blobs, fixed only by rebuild). Corrupt bookkeeping has not been observed at users. In July one unreadable `_ckpt` stopped deletes pool-wide for 4.6 h with 764k unreachable objects (that cause is fixed).
Workaround today: None; only recreate the pool and move the data.
This task's part: Makes `cas-gc-rebuild` runnable on a pool whose GC ran before: rebuild only as an exclusive `clickhouse-disks` command. Sized large, 2 weeks (7-10 d), risk high. Other tasks of the item: CAS-498, CAS-141, CAS-32, CAS-31.
Needs: Owner decision (CAS-506 question 2: exclusivity of the repair), then the work.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Owner, 2026-11-22: for cas-gc-rebuild the same exclusivity as cas-migrate-pool (all servers stopped, slots fenced) is sufficient.
---

author: merge-2917-20261123
created: 2026-11-23 17:11
---
PR 2917 (deletion intents, format generation 4) merged into `antalya-26.8` on 2026-11-23 as `9be3ad607ce` (https://github.com/Altinity/ClickHouse/pull/2917). The follow-up is unblocked. Not started; not part of PR 2941.
---
<!-- COMMENTS:END -->
