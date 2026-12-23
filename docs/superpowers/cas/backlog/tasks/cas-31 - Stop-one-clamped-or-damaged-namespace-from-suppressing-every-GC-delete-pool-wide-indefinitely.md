---
id: CAS-31
title: Keep one damaged namespace from stopping all pool cleanup
status: To Do
assignee: []
created_date: '2026-07-03'
updated_date: '2026-12-23 12:50'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'complexity:large'
  - 'risk:high'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'needs:spec'
  - 'origin:review'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:more'
  - '26.6:out-by-freeze'
  - 'ga-20261122:blocker'
  - 'ga-gate:G2'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - CA/Gc/CasGc.h
  - src/Disks/tests/gtest_cas_gc_hold_grammar.cpp
priority: high
type: design
ordinal: 38000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A damaged namespace can stop garbage collection across the whole pool. Unused objects then accumulate.

**Example.** A July soak ran 4.6 hours without deletes and accumulated 764,000 unreachable objects. Its particular cause was fixed.

**Goal.** Make the blocker visible and find safe ways to continue cleanup.

**Details.**
- Historically, `suppress_destructive = anomalies ∨ carried_holds ∨ frontier_incomplete`; current code also includes stop and an unconfirmed parent (`CA/Gc/CasGc.cpp:3203-3204`) and the suppression is pool-wide by design, because blob in-degree is a pool-wide property (`CA/Gc/CasGc.h:62-64`).
- `e337bb2c87dc` made an undecodable `_ckpt` hold only its own namespace, but that hold still closes every destructive site.
- A long persistent clamp or one damaged object therefore stops all reclamation until an operator repairs it; bytes grow without bound.
- Safety is fail-closed and correct; liveness is unaddressed.
- The 2026-07-18 S38 starvation shape is moot since `d74c726ef9e3`.
- Needs a design: e.g. which delete families are provably independent of the held namespace's edges, or an operator-visible alarm plus bounded degradation.
- Narrowing must keep invariant 1 (no delete of a still-named object).
- Provenance: BACKLOG/gc.md [clamp liveness] and #ckpt-damage-no-repair-path part (a); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A design note states which delete families, if any, may proceed while one namespace is held, with the safety argument reviewed
- [ ] #2 An operator can see from `system.cas_gc_log` or a metric which namespace has blocked destructive GC and for how many rounds
- [ ] #3 A test with one held namespace shows the agreed behavior for every destructive family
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
First recorded: 2026-07-03 (9a72dc465aa, by 'clamp liveness')

Priority raised to High (u19c review, 2026-09-26): the soak measured a complete, indefinite pool-wide GC halt (4.6 h with zero deletes, pool at 112 GB, 764k unreachable objects, manual SYSTEM CAS GC REBUILD FORCE the only unwedge), which is the charter's measured-cost criterion, not a percentage overhead.

Merged from u19c-soak (Stop one clamped or damaged namespace from suppressing every GC delete pool-wide indefinitely): Soak measurement of the liveness cost (2026-07-10, seed 991, 4.6 h exit soak): one dropped table's namespace with 63 manifests
whose committed bodies were missing clamped the fold on every pass from t+540 s, 56.8k clamp events; the leader ran 800+
Success rounds with objects_deleted=0, the pool grew to 112 GB and 764k unreachable objects, and the in-run fsck timeouts
followed from the never-shrinking pool. Integrity held (dangling=0).
The cause of that shape is fixed (`c1485f52a29`), but a permanently missing committed body still clamps. Recovering the -1 set
from the snapshot was rejected: `sourceEdgeId` is a one-way CityHash128 of (ManifestId, path) (`CA/Gc/CasBlobInDegree.cpp:164`),
so a missing body's edges cannot be enumerated. The known unwedge is `SYSTEM CAS GC REBUILD FORCE` (rebuilds from root refs;
refuses only on a live ref naming a missing body).
Provenance: utils/ca-soak/scenarios/BACKLOG.md#GC-WEDGE-REMOVAL-FOLD-2026-07-10. Forensics (all 63 refs, shards, cursors): `utils/ca-soak/scenarios/gc_wedge_forensics_20260710.txt` at 97589860bc4, deleted in 13723e501a3.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Suppression still pool-wide: `CasGc.cpp:5163-5206` `suppress_destructive = suppressed_by_intake \ | \ | parent_unconfirmed`. AC2 mostly met: `system.cas_gc_log` `namespaces_held`, `is_deletion_suppressed` (`cas_gc_log.md:69-70`), `cas_log` `NamespaceFoldHold` rows with namespace and attempts (`cas_log.md:127`). AC1 (design note, family matrix) and AC3 (test) absent. Left: Design decision (task says needs owner decision), test per destructive family.

Related: CAS-660, a failed listing of deletion intents fails every GC round, so nothing is deleted in the pool.

2026-12-23, external fault-injection report, finding 44: the ref log objects and `_ckpt` of one table were deleted through the S3 API. As reported, every later GC round logged `destructive work SUPPRESSED` and deleted nothing in the pool: no blobs of dropped tables, no log cleanup, no janitor work. Rounds still reported success, and no SQL statement clears the state. Not reproduced here. Deleting pool objects outside CAS is unsupported, so this is evidence for the pool-wide effect, not a new requirement. The missing alert is a separate task.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasGc.cpp:3658 suppressed_by_intake = anomalies || carried_holds || frontier_incomplete; :3697 result.suppress_destructive still pool-wide; no per-namespace blocking field found. Changes: label needs:decision. Pointers stale: CasGc.cpp:3203-3204 now :3658/:3697; CasGc.h:62-64 not re-checked. Owner question: Which delete families may proceed while one namespace is held (design needed, needs:spec)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 7.5–10.5 days.
Assessment: size L, estimate 7.5–10.5 days (bucket more), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Ship per-life blocker visibility first and review independent metadata cleanup while preserving the pool-wide body proof.
Finding: Shared bodies still require the full proof. Some maintenance has separate authority and hold age is only partly exposed.
Remaining work: Start with a reviewed family matrix in the GC spec. Keep shared blob body deletes, absence-driven intent decisions and any manifest work that would consume unseen edges behind their existing proof until an independent invariant is demonstrated. A held life can add an unseen edge to any hash shard, including a no-bytes copy. A repeated hold, exact body token, elapsed grace or hot LIST gives no negative reachability proof.
Links: CAS-32 and CAS-56 address repair and runbook, CAS-35 covers lost suppressed hand-off, CAS-29.6 and CAS-29.8 supply cleanup enumeration and licensing, CAS-29.10 influences recurring slice starvation, CAS-504 is the shared-body skew regression and ...
Owner questions: 1. Is the first milestone per-life diagnosis plus independent metadata progress, or must shared blob reclamation also continue while a life remains unprovable? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-31
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: Repair or restore the unprovable ref history.
Consequences: One unprovable ref history can keep GC from deleting anything pool-wide.
Exposure: Needs corruption or holds on one life.
Fix: A design task with no fix yet; L effort, risk high.
Effect on this task: No 26.6 work; the design continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б2, gate G2: no GC state that cannot be repaired).
What a user meets: GC stops on a damaged bookkeeping record and nothing repairs it: the docs say for 7 failure classes (`GC bookkeeping is corrupt`) "No repair for these refusals is available in this build", and the only advice is to recreate the pool. `cas-gc-rebuild` itself refuses with `another GC leader holds the lease` even when the leader is stopped, and on any pool where GC ever ran after `cas-migrate-pool`, that is on every pool upgraded from 26.6.
Trigger and evidence: Observed: the rebuild refusal on a migrated pool (LEDGER 2026-11-19 17:24); issue #2659 twice on 26.6.4 (leak of `stale_edge` blobs, fixed only by rebuild). Corrupt bookkeeping has not been observed at users. In July one unreadable `_ckpt` stopped deletes pool-wide for 4.6 h with 764k unreachable objects (that cause is fixed).
Workaround today: None; only recreate the pool and move the data.
This task's part: Stops one clamped or damaged namespace from suppressing every GC delete pool-wide (the July episode: 4.6 h without deletes). It also carries the diagnostic part of MAJOR М1. Other tasks of the item: CAS-506, CAS-498, CAS-141, CAS-32.
Needs: Owner decision: restore from a verified copy offline, or reconstruct.
---
<!-- COMMENTS:END -->
