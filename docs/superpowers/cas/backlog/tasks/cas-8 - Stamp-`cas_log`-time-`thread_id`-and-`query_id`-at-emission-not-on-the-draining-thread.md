---
id: CAS-8
title: Stamp CAS audit events with the emitting thread and time
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 23:19'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Primitives/CasEvent.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasEventDispatcher.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
priority: low
type: bug
ordinal: 14000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS audit rows can show the wrong query, thread, and time.

**Example.** Concurrent emitters can have an event delivered by another thread.

**Goal.** Capture the time and caller identity before the event enters the queue.

**Details.**

Historical evidence and implementation context:

`CasEvent` carries no time or caller identity (`CA/Primitives/CasEvent.h:63-77`). The sink fills `event_time` at delivery
(`CA/ContentAddressedMetadataStorage.cpp:591`) and `thread_id`/`query_id` from the current thread (`:606-607`).
`EventDispatcher::emit` (`CA/Pool/CasEventDispatcher.cpp:17-50`) hands a queued event to whichever thread is already draining,
so under any concurrency a row can carry an unrelated thread and query, and the delivery instant instead of the decision
instant. Nothing is corrupted, but the columns cannot be trusted for correlating with `system.query_log`, which is what they
exist for. The deliberate skip of `RefResolve` on a warm view-cache hit is a documented contract, not part of this.

Provenance: BACKLOG/operability-and-introspection.md#cas-log-drain-thread-attribution (2031-triage CAS-131); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `CasEvent` carries the emitter's time, thread id and query id captured at emission
- [ ] #2 A test emits from two threads while one drains and checks each row's `thread_id` and `query_id` match its emitter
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
First recorded: 2026-08-21 (5e6e8a16e82, by 'cas-log-drain-thread-attribution')

2026-12-01, stabilization batch 1: implemented (commit 44ce63cf9904 on the working branch) and then REMOVED at the final review. Stamping the event at emission copies the query id (an allocation) before the sink's exception handler. On a foreground ref-log flush that detects a foreign object in its slot, an allocation failure in the audit emission can then escape before tripMountLost and scheduleRemount (CA/Pool/CasEventDispatcher.cpp:24, CA/Pool/CasRefLedger.cpp:4657, CA/Pool/CasPool.cpp:2011): the lane is faulted but the mount-wide fence can stay open. Prerequisite for taking this task again: fence the mount and schedule the remount BEFORE emitting the audit event, with a test that forces the emission to fail. Also noted: the test's timestamp assertion samples at delivery, so it would not catch a capture moved to the drain; give the dispatcher test a controllable clock. The implementation and its tests are kept in the branch history (the commit and its revert) for reuse. Evidence: tmp/stab/batch-01/final/FINAL-REVIEW-sol.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedMetadataStorage.cpp:597-614: sink lambda sets event_time from now() and thread_id/query_id from getThreadId()/CurrentThread::getQueryId() at delivery; Pool/CasEventDispatcher.cpp:20-29 enqueues and lets an already-draining thread deliver. Changes: impact:operability; label quick-win. Pointers stale: ContentAddressedMetadataStorage.cpp:591 and :606-607 are now :599 and :613-614; CasEventDispatcher.cpp:17-50 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–7 h + CI.
Assessment: size S, estimate 5–7 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Stamp the event before enqueueing and test a forced transfer between two emitters.
Finding: Both release lines and HEAD stamp identity at delivery. A parked drain gives a deterministic wrong-query regression.
Remaining work: Add a wall-clock time point, OS thread ID and owning query ID to the existing event payload. Capture all three in `EventDispatcher::emit` before taking its queue mutex. Use one sample for both SQL time columns and move the query ID in `makeCasEventSink`. Keep the pure-data payload and the null-sink fast path, and preserve delivery serialization, reentrancy and the scope that contains per-event sink exceptions.
Links: No hard dependency. CAS-51 fixes the disabled-log sink setup at the same factory and avoids paying the new stamp cost when the log is disabled. It can follow separately. CAS-6 shares the payload header and CAS-7 shares the delivery path.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-8
---
<!-- COMMENTS:END -->
