---
id: CAS-122
title: Show the operation and errno in soak transport failures
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
references:
  - utils/ca-soak/soak/run.py
  - 'https://github.com/Altinity/ClickHouse/issues/2233'
priority: low
type: enhancement
ordinal: 160000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Show the operation, replica and errno when the soak driver catches an `OSError`.

**Why.** The current verdict calls every such error a transport failure without diagnosing its cause.

**Goal.** Make failures actionable and decide whether phase-1 checkpoints should wait for HTTP health.

**Details.**
- `utils/ca-soak/soak/run.py:1720-1729` and `:2026-2035` label every `OSError` "TRANSPORT FAILURE", naming a subsystem nothing diagnosed (the same triage misdirection #2219 complains about).
- Phase 1 makes one attempt (`transport_resilient=False`, `:251`, `:357`), and its checkpoints do not wait for HTTP health (`wait_for_healthy` is gated on `phase2`, `:1947-1948`), so any transient `OSError` becomes issue #2233's exact headline.
- Provenance: BACKLOG/operability-and-introspection.md#issue-2233-followups item (2); verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The failure verdict names the errno, the replica and the operation that failed
- [x] #2 Phase-1 checkpoints wait for HTTP health, or the report states why not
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

Identifier trace: the earliest docs mention of `OSError` is 2026-08-03 (19c3018767a); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: soak/run.py:1813 and :2154 still set kind = "TRANSPORT FAILURE". Changes: none. Pointers stale: run.py:1720-1729 and :2026-2035 moved to :1813 and :2154. Would settle it: whether the verdict text now names errno, replica and operation; the phase-1 health wait not re-read.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4.5–7 h.
Assessment: size S, estimate 4.5–7 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Attach request context where replica HTTP errors originate and name that context consistently in the terminal verdict and reproducer.
Finding: The HTTP edge knows the actual replica. The verdict uses bare OSError and last_op can refer to a different worker.
Remaining work: Attach the actual endpoint, bounded SQL operation label and original cause at `Node.query` around open/read, preserving exception classification and reroute behavior. Resolve symbolic and numeric errno from the actual cause, including `URLError.reason`; render missing errno explicitly and avoid emitting entire INSERT values. Use one renderer for both catches in `soak/run.py` and give bare infrastructure `OSError` its own verdict.
Links: CAS-121 complements this at the container level. CAS-123 covers server-side confirmation outcomes from the same incident. CAS-118 and CAS-120 touch nearby fsck handling but are independent.
Owner questions: 1. Should phase 1 keep immediate failure for an unplanned listener outage, or allow a dedicated short readiness wait before the checkpoint?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-122
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. The `TRANSPORT FAILURE` verdict names the replica, the errno and the operation. Phase 1 still fails at once, and the verdict says why.
<!-- SECTION:FINAL_SUMMARY:END -->
