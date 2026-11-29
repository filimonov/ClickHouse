---
id: CAS-405
title: "Keep CAS writes available through a two-minute store outage"
status: In Progress
assignee: []
created_date: '2026-10-18 13:52'
updated_date: '2026-11-22 22:27'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G6'
dependencies: []
priority: high
type: task
ordinal: 503000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A store outage can make CAS writes fail before the connection returns.

**Example.** With the former 30 s lease, an observed outage produced insert errors after 11–19 s.

**Goal.** Choose and validate settings that tolerate a 120 s outage with a pause instead of client errors.

**Details.**
- The default lease was 30 s; it is now 40 s. The former fixed 90 s policy became a 120 s per-request window. The original 30 s request timeout is historical.
- Earlier task title:  Choose CAS defaults that survive a two-minute object-store outage without a lost mount.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Goal: losing connectivity to the object store for about 2 minutes passes without a lost mount, without a remount and without client-visible write errors beyond a pause. Today: cas_mount_lease_ttl_ms 30 s, writes give up at the 90 s policy deadline, an attempt is bounded by the disk request_timeout_ms (30 s); RustFS read stalls of 90-100 s already fail CI (#2343). #2516 (observers wait for the declared lease, holder cap 10 min) makes a longer lease safe; #2517 turns an expired lease into a pause. Decide lease TTL and renew period, the write policy deadline, attempt timeouts; cost: slower detection of a dead member, longer GC floor hold. Context: docs/superpowers/cas/2026-10-18-open-items.md#defaults-two-minute-outage.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 On the fault-proxy stand with the store unreachable for 120 s under inserts, merges and selects: no CASMountLeaseLost, no remount, no client error other than a documented pause; new defaults documented in configuration.md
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
Experiments done 2026-10-18: tmp/cas405/REPORT.md (20 runs, base vs #2517). #2517 removes lease loss and remount for full outages of 60-180 s; oracle and fsck clean in every run. Remaining work split into CAS-405.1 (fetch/cleanup busy loop), .2 (pause = wait, not error), .3 (defaults 120/40 s), .4 (fast reclaim after crash), .5 (_ckpt give-up text). Stand fd limit fixed in 0343193ee3c.

2026-11-11 defaults review: 26.8 still fails fast (first INSERT error 11-19 s into an outage at 30/10). Write-survival rule measured: writes continue for lease - 16 s reserve - renew period (guaranteed) to lease - 16 s (best case). 120 s lease with a 10 s renew period guarantees 94 s; validated on 12 fault runs: no client error up to 60 s outages, 6 s PUT delay and 10 % random faults; 2-4 errors on 90 s faults, all from the 90 s request window (new subtask CAS-405.6). Report: docs/superpowers/reports/2026-11-11-cas-defaults-review.md on branch cas-297-defaults-review (worktree ~/workspace/ClickHouse/cas-297-defaults); run data master/tmp/cas297/runs; binary PR 2805 @41d4a78eeb9.

2026-11-17: The default mount lease is 40 s since PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit feb86da1f4a (30 s -> 120 s -> 40 s). Earlier notes that name 120 s no longer describe the default. At 40 s a restart after a kill waits about 47 s and the write window in a store outage is 14 s. The parent goal (a 120 s outage without a client error) is not met by this default.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: ContentAddressedSettings.cpp:80 default lease 40000 (note 2026-11-17: 120 s outage goal not met by it); request_window_ms already a setting at :93 with default 120000. Changes: risk set to medium; confidence set to solid; type unset -> task: type missing; parent of measured default choices. Links: Children CAS-405.1 to .6; status In Progress, last note 2026-11-17. Would settle it: a 120 s fault-proxy run on current defaults, and the state of children .2 .4 .6.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 1.5–2.5 d qualification.
Assessment: size M, estimate 1.5–2.5 d (bucket 2-3d), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Choose whether the two-minute availability target applies to the product defaults or a supported profile, with an explicit hard-restart budget.
Finding: The 40 s lease still refuses writes, and 120 s request expiry leaves no recovery margin for a two-minute fault.
Remaining work: Baseline shipped defaults in `tmp/cas405/stand/exp.py` and run the agreed profile with queries already in flight at injection. Sweep renewal and peer-GC phase for global and isolated 120 s hang, plus 503 and read stall. Record first/last client error by deadline or admission reason, epoch, pause/recovery, loss/remount counters, merge and fetch attempts, exact replicated rows, complete fsck and the independent immediate-restart/leave-dead timings.
Links: CAS-405.2 and .6 cover wait and request budget. CAS-405.3 and CAS-480 cover shipped lease tuning. CAS-405.4 is a potential prerequisite only if a longer lease and short hard-restart SLO are both required. CAS-475 covers mixed-build rollout safety.
Owner questions: 1. Is 120 s without client errors required at defaults, at a documented optional profile, or deferred in favor of the 60 s hard-restart budget? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-405
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б7, gate G6: writes survive storage stalls).
What a user meets: During a 10-20 s storage stall `CREATE`/`INSERT` fail with code 210 ("gave up at the lease deadline", "no lease budget") although the store is alive. A write fails at once when less of the mount lease remains than the next request needs, even if renewal is in progress and the mount would survive. The default lease is 40 s and the request window 120 s, so a two-minute fault has no margin.
Trigger and evidence: Observed: 12 h stand (b) 2026-11-21: 66 failed `CREATE`/`CLONE AS`, 28 of them with those messages, mostly without a single attempt; stand 2026-11-19, 30 min: 1,069 failed `CREATE` behind 10 s renewal delays; TSan CI: an 18 s process stall failed an `INSERT` (CAS-446); issue #2343: RustFS did not answer GET for 90-100 s, code 210. Plain MergeTree on S3 would wait such delays out with retries. Side effect: every aborted `CREATE` leaves a permanent catalog row (MAJOR М2).
Workaround today: Retry on the client; a longer lease lowers failures at the cost of a slower takeover after a crash.
This task's part: Choose CAS defaults that survive a two-minute outage; qualification 1.5-2.5 d. Other tasks of the item: CAS-405.2, CAS-185, CAS-446. It is already In Progress.
Needs: Owner decision (CAS-405 question 3; CAS-185).
---

author: measurement-20261122
created: 2026-11-22 15:42
---
Measurement 2026-11-22 on the stabilization series head (binary of 06a7be5aa58; local two-server stand, whole store paused with docker pause for N seconds, light steady load, 3 repetitions per length; report tmp/intents/measure/l2/RESULT.md). Settings in effect (from the server's CasRequestBudget log line): lease 40 s, renewal every 10 s, attempt timeout 5 s, safety margin 2 s, write reserve 16 s, request window 120 s (docs/en/antalya/cas/configuration.md still says a 30 s lease). Result by stall length, INSERT ok/failed and CREATE ok/failed: 2 s 1237/0, 316/0; 5 s 1252/0, 316/0; 10 s 1251/0, 318/0 (max wait 11.3 s); 20 s 1251/4, 313/3 (failures in 2 of 3 repetitions, depending on how long before the stall the last renewal ran); 40 s 1274/314, 314/41; 90 s 1142/1849, 306/308. Threshold: a 10 s stall is ridden out as a wait; 20 s is borderline; from about 14-24 s into a stall writes are REFUSED at once, not paused. What trips is the 16 s write reserve on the 40 s lease (writes stop once less than 16 s of confirmed lease remain); the 120 s request window never trips. Dominant errors, code 210: 'the operation is no longer admitted -- the mount lease has too little time left ... writes are paused and resume once the lease renewal is confirmed' (INSERT) and 'no lease budget for one more request' (CREATE). Recovery: first successful INSERT 0.03-1.4 s after the store returns (4.6 s once); at 90 s the lease expired and the same epoch was re-acquired, not fenced (both servers were stalled together, so no peer could fence). Data: every acknowledged INSERT present exactly once, no failed INSERT landed, fsck dangling 0, GC 43 successful rounds and no abort. 4 Creating catalog rows left by 352 failed CREATEs, not cleared in a 150 s drain. Not shown: throttling, slow responses, 503 bursts, a stall of one server only.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Owner, 2026-11-22: the ideal is to ride out 90 or better 120 seconds, but a longer lease lengthens the wait for a new lease after a hard restart; the 40 s lease stays for now. A move to 120 s is not excluded but is not a small fix: do not raise it again as a quick decision.
---
<!-- COMMENTS:END -->
