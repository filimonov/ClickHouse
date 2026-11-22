---
id: CAS-185
title: >-
  Decide whether a query that hits a transient mount-lease fence waits for the
  remount instead of failing
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 00:58'
labels:
  - 'area:mounts'
  - 'area:write-path'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:half-day'
milestone: m-8
dependencies: []
references:
  - docs/superpowers/cas/2026-09-04-stateless-lane-triage.md
  - R/Pool/CasServerRoot.cpp
priority: medium
type: design
ordinal: 242000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Under S3 endpoint saturation the renewer fenced after 3 attempts in 9068 ms; 371 "mount lease not held" lines followed, almost all self-healing background retries.
Two tests surfaced it to a synchronous client as `Code: 210 ... mount lease not held`: `01128_generate_random_nested` (INSERT's ref-log append) and `02581_share_big_sets_between_mutation_tasks` (`StorageMergeTree::waitForMutation`). Frequency 2/11137 on the local CA-s3 lane.
The fence itself is correct and fail-close. Open: should such a query wait for the remount, bounded by its own timeout, and where does that wait belong (ref-lane append, `waitForMutation`, or a disk-level "mount recovering" retry)?
Related: `txn-metadata-store-noexcept-class-fix` (the same retry-later reaching synchronous callers).

Provenance: BACKLOG/ref-protocol.md#cas-transient-lease-fence-surfaces-to-clients. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792: no wait-for-remount path exists.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The owner records a decision on where, if anywhere, a query waits for a remount
- [ ] #2 If a wait is chosen, a test forces a fence during an `INSERT` and the query succeeds after the remount within its timeout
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
First recorded: 2026-09-04 (bbe9972e7a1, by 'cas-transient-lease-fence-surfaces-to-clients')

2026-10-08: decision deferred by the owner.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no wait-for-remount path in ContentAddressed headers (only writesPausedSinceBootMs at CasMountRuntime.h:344); decision deferred 2026-10-08. Changes: none. Links: Overlaps CAS-405.2 (write pause as a wait); related txn-metadata-store-noexcept-class-fix. Would settle it: whether CAS-405.2 (write pause becomes a wait) decides this question for writes, leaving only waitForMutation. Owner question: Where, if anywhere, does a query wait for a remount: ref-lane append, waitForMutation, or a disk-level retry?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 2–4 h decision or 4–6 d with both waits.
Assessment: size M -> L, estimate 2–4 h (bucket half-day), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Keep fail-fast after possible publication and decide separately whether fresh write admission and synchronous mutation observation may wait.
Finding: Fresh admission can wait safely. A durable unacknowledged promotion may duplicate on replay. ALTER observes a separate status.
Remaining work: Record the policy first. If approved, put a cancellable, deadline-bounded wait at fresh CAS write admission, before the build captures an epoch and outside parts, ref-lane and remount locks. Wake on completed remount, terminal decommission or identity loss, and shutdown. Recheck lifecycle, generation and request budget on entry. Preserve all sent/ambiguous append outcomes and old-generation refusals.
Links: CAS-405.2 shares bounded admission and cancellation work but expressly wants no epoch change. CAS-177 covers a specific transaction metadata retry. CAS-181 shares caller cancellation considerations. No hard dependency for deciding policy.
Owner questions: 1. Keep immediate refusal after actual lease loss, or allow a bounded wait for new writes before epoch capture? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-185
---
<!-- COMMENTS:END -->
