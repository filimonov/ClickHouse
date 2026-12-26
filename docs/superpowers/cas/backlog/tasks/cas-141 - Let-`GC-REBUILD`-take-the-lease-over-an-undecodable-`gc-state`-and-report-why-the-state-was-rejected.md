---
id: CAS-141
title: Repair undecodable GC state and explain the refusal
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:tooling'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G2'
milestone: m-8
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - src/Disks/tests/gtest_cas_gc_rebuild.cpp
documentation:
  - docs/en/sql-reference/statements/system.md
  - docs/en/antalya/cas/operations/debugging.md
priority: low
type: bug
ordinal: 183000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A damaged GC state stops collection, and the rebuild command cannot repair it.

**Example.** With garbage in `gc/state`, `GC REBUILD FORCE` reaches the same decoder and fails with `CORRUPTED_DATA`.

**Goal.** Support a safe recovery path and report why the state could not be decoded. Keep regular rounds fail-closed.

**Details.**
- Current review: Gc/CasGc.cpp:5451-5463,5596,6160: the decode error is swallowed and lease acquisition decodes again.
- Correction: Treat replacing undecodable state under the observed etag as an option, not an established safe fix. Recovery must preserve holds and fence prior requests.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - An undecodable `gc/state` is the disaster `GC REBUILD` exists for, and it cannot recover it.
  - `rebuildBaseline` classifies the bytes correctly: its decode sits in an empty `catch (...)` (`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp:4073-4080`).
  - It then calls `acquireOrRenewLease` (`:4206`), which decodes the same bytes again with no `try` (`:4761`).
  - So `GC REBUILD FORCE` throws `CORRUPTED_DATA` in exactly that case.
  - The only workaround, deleting `gc/state` from S3 by hand, is documented nowhere.
  - The empty catch also drops the decode message, so the operator cannot tell real damage from an environmental failure.
  - No gtest covers rebuild over garbage `gc/state` bytes (`src/Disks/tests/gtest_cas_gc_rebuild.cpp` covers absent state and damaged seals only).
  - Fix: the rebuild's lease acquisition treats an undecodable current body as replaceable under the observed etag.
  - Regular rounds keep failing closed.
  - Provenance: BACKLOG/gc.md#rebuild-cannot-recover-undecodable-gc-state (opus review B8) and #rebuild-gcstate-decode-reason-unreported (2031-triage CAS-069).
  - Same entry path as CAS-44.
  - Verified 2026-09-26 against d4be7f7045a and 0dbbd797792 (identical).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest writes garbage `gc/state` bytes; `rebuildBaseline(force)` performs and the next regular round succeeds
- [ ] #2 A regular round over the same garbage still throws `CORRUPTED_DATA` (fail-closed unchanged)
- [ ] #3 The rebuild logs the decode exception and names the reason on its report row
- [ ] #4 The rebuild docs state the undecodable-state case and no longer need a manual S3 delete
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
- First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-069')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1+AC2: `gtest_cas_gc_rebuild_lost_state.cpp:334` `GarbageStateIsReplacedOnItsToken` (regular round throws `CORRUPTED_DATA`; rebuild replaces on the read token; next regular round succeeds). AC4: `debugging.md:539` "does not decode ... run it on any one server". Failure path names decode error (`CasGc.cpp:6932-6933`, test `gtest_cas_gc_rebuild.cpp:1027`). Left: AC3 on the success path: the decode message is not logged and not in the report row (`state_decode_error` is only appended to a thrown exception). Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.

2026-12-22: CAS-659 covers the case where the store refuses to return gc/state: DROP TABLE hangs and REBUILD FORCE fails.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (8c0ec2ef0daf). Criteria 1, 2 and 4 are met. Criterion 3 in part: the rebuild logs the decode error, but its report row does not name it. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGc.cpp rebuildBaseline (:4757) still decodes gc/state inside `catch (...) // NOLINT(bugprone-empty-catch)` (~:4796-4801); acquireOrRenewLease (:5434) decodes the same bytes at ~:5467 with CORRUPTED_DATA throws and no undecodable-state replacement path. Changes: none. Links: same entry path as CAS-44, CAS-142. Pointers stale: CasGc.cpp:4073-4080/:4206/:4761 moved (rebuildBaseline now :4757, acquireOrRenewLease :5434).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 3.5–5.5 days after decision.
Assessment: size S -> M, estimate 3.5–5.5 days (bucket 2w), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Fix the dropped diagnostics independently and decide what recovery evidence is required before permitting replacement of corrupt state.
Finding: Rebuild drops the decoder reason, then decodes again. A safe claim also needs recoverable holds and prior-request fencing.
Remaining work: First log the object key and typed decoder error and carry a bounded diagnostic in `RebuildReport`, the SQL row, CLI output and failure message as appropriate. Propagate transport errors, unsupported formats, shard mismatches and unrelated exceptions. For the repair, prefer explicit `FORCE` with an enforced recovery precondition. Bind seal planning and the recovery-only lease claim to the same observed corrupt version.
Links: CAS-44 owns seal discovery, CAS-144 owns live-writer exclusion, CAS-343 is relevant to outstanding-request bounds, and CAS-142 overlaps refusal diagnostics and attempt identity. CAS-145 depends on recovery for its garbage-state soak variant.
Owner questions: 1. Should corrupt-state repair require a fenced cold/offline recovery workflow, or must online SQL repair be supported with a provable interlock? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-141
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: None supported today.
Consequences: A damaged `gc/state` halts every regular round and blocks the rebuild command.
Exposure: Needs a damaged GC state object.
Fix: Diagnostics only are small; the repair needs an owner decision on recovery evidence.
Effect on this task: No 26.6 work; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б2, gate G2: no GC state that cannot be repaired).
What a user meets: GC stops on a damaged bookkeeping record and nothing repairs it: the docs say for 7 failure classes (`GC bookkeeping is corrupt`) "No repair for these refusals is available in this build", and the only advice is to recreate the pool. `cas-gc-rebuild` itself refuses with `another GC leader holds the lease` even when the leader is stopped, and on any pool where GC ever ran after `cas-migrate-pool`, that is on every pool upgraded from 26.6.
Trigger and evidence: Observed: the rebuild refusal on a migrated pool (LEDGER 2026-11-19 17:24); issue #2659 twice on 26.6.4 (leak of `stale_edge` blobs, fixed only by rebuild). Corrupt bookkeeping has not been observed at users. In July one unreadable `_ckpt` stopped deletes pool-wide for 4.6 h with 764k unreachable objects (that cause is fixed).
Workaround today: None; only recreate the pool and move the data.
This task's part: Diagnostic for a damaged `gc/state`, which stops all rounds while rebuild trips over the same decoder; the GA assessment puts 0.5 d of this into the GA minimum. Other tasks of the item: CAS-506, CAS-498, CAS-32, CAS-31.
Needs: Just the work (0.5 d).
---
<!-- COMMENTS:END -->
