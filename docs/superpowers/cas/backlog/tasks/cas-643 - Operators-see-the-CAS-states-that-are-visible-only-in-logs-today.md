---
id: CAS-643
title: Operators see the CAS states that are visible only in logs today
status: To Do
assignee: []
created_date: '2026-12-18 20:14'
labels:
  - 'area:observability'
  - 'impact:operability'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:soak'
dependencies: []
priority: medium
type: enhancement
ordinal: 746000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Blind operator rounds 5 and 6 and the regression runs of 2026-12-16/17 found CAS states that an operator sees only in server logs or by hand-built queries. Each signal needs a server change and is small; together they need one pass over names and cost, so they are one task. The owner picks the subset.

Code checked at `antalya-26.8` `8d82ccf86e4c`; `CAS/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. "PR 3144" = the open pool statistics PR.

| signal | today | proposed | evidence |
|---|---|---|---|
| bytes held by outdated parts | `blobs_referenced_payload_bytes` (PR 3144) counts all bytes a manifest references, outdated parts inside `old_parts_lifetime` included; nothing splits it | bytes referenced only by outdated parts, or active and outdated bytes per namespace (also answers "storage per table") | 48% of "live" bytes were outdated parts (`tmp/intro/mon7/GAPS.md` item 2); 1.1-2.3 GB referenced vs 47.6 MB active (blind 6, G15) |
| pool members by state | no metric counts slots by state; PR 3144 adds `server_roots_live`, `server_roots_fenced` only; `Expired`, `Terminated`, `Retired`, `Corrupt` are only rows of `system.cas_pool_members` | gauge per state | 102 of 138 slots `Terminated` and invisible to Prometheus (blind 6, G1) |
| member claim time | no column (`src/Storages/System/StorageSystemCasPoolMembers.cpp:55-78`) | `claim_time` column | both operators asked when members joined (blind 6, G4) |
| store errors by caller | `cas_requests_total{object, request, outcome}`; no label says which caller (insert, merge, GC, `DROP`) failed; `502` seen only in `text_log` | caller dimension; the error class itself is CAS-631 | blind 6, G17 |
| slowest GC phase | phase times only as `system.cas_gc_log` rows; metrics are round-level (`CASGCRoundRunningSeconds`, `CASGCLastSuccessfulRoundDurationSeconds`, `CAS/CasDiskMetrics.cpp:84-135`) | gauge of the last round's slowest phase and its seconds | every operator rebuilt the phase table by hand (blind 6, G20) |
| `ReconcileNamespaceCatalog` progress | the phase never calls `GcPhaseTimer::publish` (`CAS/Gc/CasGc.cpp:1708-1722`), so `phase_work_done` stays `NULL` while it runs | rows erased against rows planned as work done | 133 s phase with no progress (blind 6, G8) |
| bytes deleted per round | `system.cas_gc_log` has `blobs_deleted`, `manifests_deleted` counts, no bytes (`src/Interpreters/ContentAddressedGarbageCollectionLog.cpp:96-111`) | stored bytes deleted per attempt | `tmp/intro/audit/recent.md` item 8 |
| paused write | a renewal that needed retries is logged as `MountLeaseRenew` `Ok` with `AttemptRetried`; one that lost the lease as `Failed` (`CAS/Pool/CasServerRoot.cpp:340-362`). A write pause has no `cas_log` row, only `CASMountWritePauses` and `CASDiskWritesPaused` | `cas_log` rows for pause and resume of writes, with the cause | during 503 bursts on lease renewals the operator saw only `Ok` rows while one insert in six failed with code 210 (`GAPS.md` items 20-21) |
| dead server's slot | stays `Live` until lease expiry plus half the lease time as clock margin; `Expired` about 20 s before the server returns; no ETA column | expected release time in `system.cas_pool_members` (or the formula in `health.md`) | runbook says about 50 s for a 643 s wait (blind 6, G10) |

Kit-only items, no server change, belong to CAS-639: a rule on lock waits (`CASRefQueueWaitMicroseconds` reached 1810 s in 18 min; the panel exists in `cas-prom-incident.json`, no rule) and a rule on the age of the oldest `Removing` namespace (`namespaces_removing_oldest_age_rounds` of PR 3144).

Not gaps at the base, dropped from the list: a separate give-up counter (`CASRequestGaveUp`, `src/Common/ProfileEvents.cpp:898`); `MountClaim` rows after a restart and `SYSTEM CAS DROP POOL MEMBER` rows (`PoolMemberRemoveStart`, `PoolMemberRemove`, `docs/en/operations/system-tables/cas_log.md:128-137`).

Sources: `tmp/obs-eval/blind6/score/FINDINGS.md` (item 4 table, item 6 ranking), `tmp/obs-eval/blind5/score/FINDINGS.md`, `tmp/intro/mon7/GAPS.md`, `tmp/intro/night/MONITORING-OBSERVATIONS.md` items 1-5, 9-11. Related: CAS-631 (error classes), CAS-633 (cost of state metrics), CAS-639 (alert tuning), CAS-289 (monitoring kit).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The owner's chosen subset is recorded in this task
- [ ] #2 Each chosen signal has a name in `docs/en/antalya/cas/operations/monitoring.md` and a test that moves it
- [ ] #3 The monitoring kit shows each chosen signal (panel or rule), with a promtool case for every new rule
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
