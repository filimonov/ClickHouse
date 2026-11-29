---
id: CAS-293
title: Do not count rejected replication tasks as attempts
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:replication'
  - 'area:upstream'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'needs:repro'
  - 'upstream:unverified'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - src/Storages/StorageReplicatedMergeTree.cpp
  - src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp
  - src/Storages/MergeTree/BackgroundJobsAssignee.cpp
  - src/Storages/MergeTree/MergeTreeBackgroundExecutor.cpp
priority: medium
type: upstream
ordinal: 367000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A full background executor can increase a replication entry’s attempt count without running it.

**Example.** A rejected `scheduleFetchTask` still follows selection, which increments `num_tries`.

**Goal.** Count an attempt only when the executor accepts the task.

**Details.**
- `scheduleDataProcessingJob` selects a queue entry first. Selection builds `CurrentlyExecuting`, which does `++entry->num_tries` and sets `last_attempt_time` (`src/Storages/MergeTree/ReplicatedMergeTreeQueue.cpp:2019`). It then ignores the result of all four `schedule*Task` calls (`src/Storages/StorageReplicatedMergeTree.cpp:4390-4432`). `trySchedule` returns false when the executor is at `max_tasks_count` (`src/Storages/MergeTree/MergeTreeBackgroundExecutor.cpp:169`). So while the common, fetch or merge pool is full, an entry's `num_tries` grows without the entry running. `num_tries` sets the exponential postpone after a failure (`ReplicatedMergeTreeQueue.cpp:1637`) and is what operators read in `system.replication_queue`. Same code on upstream/master. The observation behind the roadmap bullet is not recorded.
- Provenance: umbrella-roadmap.md section 4 bullet '`num_tries` when the common pool is full'; filed 2026-09-26 (user decision). The bullet was introduced in 74f60f0a3a5 with no source observation. Verified 2026-09-26 against c16a2589f56 (cas-gc-rebuild), 8d62c314ec1 (altinity/antalya-26.6) and upstream/master.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test fills the common executor and shows `num_tries` of a waiting entry does not grow while `trySchedule` refuses it
- [ ] #2 A refused schedule leaves the entry's `num_tries` and `last_attempt_time` as they were before selection
- [ ] #3 The change is prepared as an upstream pull request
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `ReplicatedMergeTreeQueue` is 2026-06-02 (019f825a59a); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: StorageReplicatedMergeTree.cpp:4440-4449 on the checked branch: scheduleMergeMutateTask and scheduleCommonTask results are ignored and the function returns true. Changes: none. Pointers stale: StorageReplicatedMergeTree.cpp:4390-4432 moved to about 4440-4490. Would settle it: upstream search with function names returned no PRs (search was generic); no matching merged or open upstream change confirmed. Upstream: unverified.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 8–12 h.
Assessment: size S -> M, estimate 8–12 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Extend the upstream common-pool regression to measure attempt accounting and count at the first execution step.
Finding: Selection still counts refused jobs on all checked refs. Upstream #132001 fixes retry delay and supplies a fixture.
Remaining work: Keep the selection reservation, fairness splice, and assignee retry policy. Move the two field updates into one lock-protected queue operation called from `StorageReplicatedMergeTree::processQueueEntry` before the queue lambda runs (:4359–4367) and once on entry to `State::NEED_PREPARE` before the existing-part check in `ReplicatedMergeMutateTaskBase::executeImpl` (:191–211).
Links: No backlog prerequisite or duplicate found. Upstream #132001, addressing #131617, provides the regression fixture and owns time-to-retry after refusal. Keep the accounting fix upstream-sized and decide any Antalya backport after it is qualified.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-293
---
<!-- COMMENTS:END -->
