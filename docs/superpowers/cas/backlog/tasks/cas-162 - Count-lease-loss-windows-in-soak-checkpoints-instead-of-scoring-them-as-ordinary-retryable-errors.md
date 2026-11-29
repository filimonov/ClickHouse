---
id: CAS-162
title: Report lease-loss windows in soak checkpoints
status: To Do
assignee: []
created_date: '2026-08-20'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:testing'
  - 'area:mounts'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/soak/cluster.py
  - 'https://github.com/Altinity/ClickHouse/issues/2243'
  - 'https://github.com/Altinity/ClickHouse/issues/2332'
priority: medium
type: task
ordinal: 208000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Count lease-loss windows and mount-lease keeper errors during a soak.

**Why.** The harness treats lease refusal as retryable, so availability gaps can be hidden in its verdict.

**Goal.** Report each node’s window count and total duration.

**Details.**
- `soak/cluster.py` classifies "mount lease not held" (210) as retryable (`utils/ca-soak/soak/cluster.py:24-28`, `:199-218`), so a soak rides through a #2243-style lease loss and scores it recoverable.
- Lease loss without a store outage is a live theme (issues #2332, #2421, #2243); the harness should make it visible.
- Add a checkpoint detector that counts `TransientNotLive` windows and mount-lease keeper errors, from `system.cas_log` mount events or `metric_log`, and reports them in the scenario verdict.
- Provenance: BACKLOG/mounts-and-lifecycle.md#issue-2243-port-exhaustion-lease (housekeeping: soak-harness blind spot); verified 2026-09-26 against b1c34d03479 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A soak checkpoint reports the number and total duration of lease-loss windows per node
- [ ] #2 A scenario that forces a lease loss shows a non-zero count in its verdict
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
First recorded: 2026-08-20 (d61e8ac938c, by 'issue-2243-port-exhaustion-lease')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no TransientNotLive / lease-loss window counter under utils/ca-soak/soak (grep found only a comment at cluster.py:211). Changes: none. Would settle it: checkpoint code not read in full.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 days + stand.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Add per-node lifecycle accounting, with the exact duration sourced from the runtime transition if sampled bounds are insufficient.
Finding: Retries already have a fence class. Product counts actual losses once, but soak has no window count or duration.
Remaining work: Add a per-node, restart-aware loss baseline and checkpoint report in `soak/signals.py` and `soak/run.py`, plus the same measurement in scenario results. Count the product event, keep physical renewal retries and the last renewal error as diagnostics, and preserve driver retry behavior and correctness gates. For exact duration, pair the winning loss transition with Live or a terminal end by disk/runtime generation.
Links: CAS-150 overlaps exact begin/end measurement. CAS-298/CAS-344 establish the pause control, CAS-41 supplies a peer-fence scenario, and CAS-507 owns unified harness delivery. CAS-152 can supply a workload to characterize.
Owner questions: 1. Does duration require exact `TransientNotLive` transition timing or an explicitly bounded sampling estimate? 2. For multiple disks on a node, should the total sum mount durations or report time with any mount lost? 3.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-162
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М9, gate G6: writes survive storage stalls).
What a user meets: A parallel `SELECT ... FINAL` exhausts ports and the mount loses its lease for 35 s.
Trigger and evidence: Issue #2332.
Workaround today: Raise `http_keep_alive_timeout`.
This task's part: Counts lease-loss windows in soak checkpoints instead of scoring them as ordinary retryable errors; issue #2332 context. Other task of the item: CAS-75.
Needs: Just the work: medium, 1 week.
---
<!-- COMMENTS:END -->
