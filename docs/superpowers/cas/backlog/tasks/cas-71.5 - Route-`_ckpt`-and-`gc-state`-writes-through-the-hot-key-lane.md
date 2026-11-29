---
id: CAS-71.5
title: "Decide whether GC lease writes need the hot-key lane"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
dependencies:
  - CAS-176
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCkpt.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
documentation:
  - docs/superpowers/specs/2026-09-04-cas-hot-key-write-lane-design.md
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f31
parent_task_id: CAS-71
priority: low
type: feature
ordinal: 96000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage-collector lease writes can contend on the shared state object.

**Example.** Multiple contenders can issue writes to `gc/state`.

**Goal.** Measure contention and decide whether to route GC lease writes through the lane.

**Details.**
- Historical scope: both used `readModifyWrite`: `publishCkpt` (`R/Pool/CasRefCkpt.cpp:259`) and `Gc::acquireOrRenewLease` (`R/Gc/CasGc.cpp:4741`).
- Per site the change is `readModifyWrite` to `submit` in a `Conflict` loop with the pause rule.
- Former gate, now obsolete because the function was removed: `publishCkptContribution`'s `decide` counts its runs and records its decline reason in captured locals the caller reads, so a re-run on a fresh base double-reports; move both out of the closure first.
- Go/no-go for leaving `_ckpt` on `readModifyWrite`: 40·M requests per second per contended key for M writers, and 429/`SlowDown` not above today's.
- Owner decision F31 item 2 (`u11-refproto:#part-publish-zero-gets`) rewrites `publishCkpt` as an optimistic write from a cached etag; decide this subtask after that lands.
- Provenance: BACKLOG/performance.md#hot-key-lane-phase-b item 5.
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
- Update 2026-11-21: Scope is `gc/state` only (`Gc::acquireOrRenewLease`, `CasGc.cpp:783`).
- The `_ckpt` half and AC #1 (`publishCkptContribution`) are obsolete: the function is removed.
- The title and AC#2 have now been restated for `gc/state`.
- For the lease-only study, measure physical GETs, writes, 412s, 429s and `SlowDown`. Also record lease phase time and completed rounds. Compare same-pool and cross-member contention. Distinguish acquisition from fold commits and heartbeat traffic. See CAS-167 for the earlier checkpoint study.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Record that the removed `publishCkptContribution` makes its former re-run test obsolete.
- [ ] #2 Record whether `gc/state` should use the lane, with the measured request rate per contended key.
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
First recorded: 2026-09-26 (b1c34d03479, by 'hot-key-lane-phase-b item 5')

After CAS-487 merges the `_ckpt` half of this task is obsolete: `publishCkptContribution` is removed, so AC #1 has no subject. The `gc/state` half is unaffected and stays open.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit 18be198c7ab: an append is one `_log` create; `_ckpt` is written only at creation and by snapshot publication. The premise "an append is 4 requests" no longer holds. This task keeps only `gc/state`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: publishCkptContribution no longer exists under ContentAddressed/ (grep empty), so the _ckpt half and AC#1 have no subject (task note 2026-11-17, PR 2831); the gc/state half remains: Gc/CasGc.cpp:783 acquireOrRenewLease still used and the gc/state write still goes through readModifyWrite. Changes: description: Update paragraph appended. Pointers stale: CasRefCkpt.cpp:259 publishCkpt and CasGc.cpp:4741 moved; publishCkptContribution removed.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: M (unchanged). Estimate: 1–2 days measurement.
Assessment: size M, estimate 1–2 days (bucket 2-3d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Measure contention on the GC lease key and keep the current request path unless the measurement shows that local serialization would help.
Finding: Routine GC is already locally serialized. Cached revalidation can arm and consume a steal observation in one tick.
Remaining work: Replace the old checkpoint criteria with a measurement and a decision for lease acquisition. Record per-key physical GETs, writes, 412s, 429s/`SlowDown`, lease phase time and completed rounds on representative same-Pool and cross-member contention. Separate acquisition from fold commits and heartbeat traffic.
Links: Parent CAS-71 and its CAS-70.3 evidence gate; the catalog benchmark alone cannot qualify this key. Remove the historical CAS-176 dependency for the lease-only rewrite since CAS-487 has removed the per-append checkpoint.
Owner questions: 1. Should a release-line checkpoint study remain open for 26.6 under CAS-167, or is the decision scoped to 26.8? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-71.5
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Checkpoint and lease write contention (performance study).
Exposure: Busy pools.
Fix: 1-2 days of measurement.
Effect on this task: The 26.6 checkpoint study is dropped; the decision is scoped to 26.8.
---
<!-- COMMENTS:END -->
