---
id: CAS-1
title: Make per-disk garbage collection health clear to operators
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
  - 'ga-20261122:major'
milestone: m-7
dependencies: []
references:
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - src/Interpreters/ServerAsynchronousMetrics.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGcScheduler.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
  - docs/superpowers/cas/umbrella-roadmap.md
  - docs/en/antalya/cas/operations/monitoring.md
priority: medium
type: enhancement
ordinal: 1000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection health does not clearly show why a disk is idle or how much deletion work remains. An operator can miss growing storage costs.

**Example.** The process-local `pending_reclaim` count can become negative after a restart while it deletes an earlier backlog.

**Goal.** Give operators accurate per-disk health signals and document their states and alert behavior.

**Details.**
- The GC-health snapshot (`CasGcScheduler::gcHealth`, `CA/Gc/CasGcScheduler.cpp:469`) feeds `system.cas_mounts`
(`src/Storages/System/StorageSystemContentAddressedMounts.cpp:52-55`, `:201-214`) and the `CASGC*_<disk>` asynchronous
metrics (`src/Interpreters/ServerAsynchronousMetrics.cpp:385-391`). The earlier audit found three ambiguous or wrong readings and two documentation mistakes. The first deployment blocks on alerts being in place. The age now returns `NULL` until a round succeeds, rather than zero; alerts must handle `NULL` explicitly.
Audit 2026-09-25 (F13, F25) confirmed both the negative backlog and the stuck-at-zero age live on otel.demo.
Roadmap §3 "Fix misleading metrics" carries the same ask.
- Provenance: BACKLOG/operability-and-introspection.md#gc-health-zero-is-ambiguous (2031-triage CAS-098); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 All four subtasks are done
- [ ] #2 `operations/monitoring.md` documents each GC-health column and metric with the states it can express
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
First recorded: 2026-08-21 (20329364650, by 'gc-health-zero-is-ambiguous')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: `system.cas_gc` has `state` (`Disabled`, `Running`, `Stopped`, `Idle`, `Follower`), `gc_stopped_since`, `last_success_time`; async `CASGCIsStopped_<disk>`, `CASGCStoppedSeconds_<disk>`; documented in `docs/en/operations/system-tables/cas_gc.md` ("States") and `monitoring.md:243-250`. CAS-1.1, CAS-1.4 are in `completed/`. Left: AC1 needs CAS-1.2 and CAS-1.3 closed on the board. CAS-1.2 AC3 (rate-limited periodic warning while GC is stopped or disabled) is not in code: `CasGcScheduler.cpp` has one `LOG_WARNING` (line 384, unrelated). "shed" in the title still undefined. Never-led and follower share `Follower`. Priority critical -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: AC1 needs all four subtasks; child CAS-1.3 is still open (pending_reclaim still a process-local counter, Gc/CasGcScheduler.cpp:319,548); children 1.1, 1.2, 1.4 states not checked. Changes: type enhancement -> task: umbrella of four subtasks; the work is in the children. Links: Children CAS-1.1 to CAS-1.4.
---

author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21 (correction by the controller): the type was changed enhancement -> task without a stated reason; restored to enhancement.
---

author: deep-grooming-20261122
created: 2026-11-22 00:56
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3.5–5 days.
Assessment: size M, estimate 3.5–5 days (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: do now: Keep the umbrella open and deliver the scheduler-state signal and durable backlog through their respective subtasks.
Finding: Never-led age shipped. STOP and disabled are still ambiguous, and pending_reclaim is still process-local.
Remaining work: For CAS-1.2, reuse the ungated per-disk metadata snapshot to publish the operator/config state on local and synthesized rows, with peer rows `NULL`. Show terminal/unavailable independently of an operator stop. Resolve the metrics contract in the child: the notes choose immediate `system.metrics`, but `src/Storages/System/StorageSystemMetrics.cpp:31–37` iterates static process-wide `CurrentMetrics`.
Links: CAS-1.1 is delivered. CAS-1.2, CAS-1.3 and CAS-1.4 are independently actionable and precede umbrella closure. CAS-1.2 and CAS-1.3 unblock their CAS-289.3 dashboard panels. C5 in the GC-round design overlaps CAS-1.3.
Owner questions: 1. Does “shed” in the title mean a deferred round, a round with destructive work suppressed, or wording to remove? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-1
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М1, gate G4: pool is operable and verifiable).
What a user meets: Operators cannot tell a stopped, a disabled and a blocked GC apart; the debt is counted in process memory and resets on restart; it is not visible which table holds deletes back.
Trigger and evidence: Reasoned from the study of the tasks; no observation is recorded for this item.
Workaround today: None recorded.
This task's part: Makes the per-disk GC health surface tell never-led, stopped, disabled and shed states apart; priority critical, 3.5-5 d. Other tasks of the item: CAS-1.2, CAS-1.3, CAS-31, CAS-4, CAS-3.
Needs: Just the work.
---
<!-- COMMENTS:END -->
