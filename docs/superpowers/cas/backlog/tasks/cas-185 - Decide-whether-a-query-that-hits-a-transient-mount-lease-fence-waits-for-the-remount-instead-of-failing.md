---
id: CAS-185
title: 'Decide whether queries wait for a CAS remount'
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:medium'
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
  - 'ga-20261122:blocker'
  - 'ga-gate:G6'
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
**Problem.** A query can fail when a mount briefly loses its lease, even if the disk later remounts itself.

**Example.** Under S3 saturation, two tests received `Code: 210 ... mount lease not held` from an `INSERT` and a mutation wait.

**Goal.** Decide whether queries should wait for recovery, and where to put a bounded wait if chosen.

**Details.**
- The renewer fenced after 3 attempts in 9068 ms. The log then contained 371 `mount lease not held` lines, almost all from self-healing background retries.
- `01128_generate_random_nested` exposed the error during an `INSERT` ref-log append. `02581_share_big_sets_between_mutation_tasks` exposed it through `StorageMergeTree::waitForMutation`. Frequency was 2/11137 in the local CA-s3 lane.
- The fence is correct and fail-closed. Options include the ref-lane append, `waitForMutation`, or a disk-level "mount recovering" retry. Any query wait needs a decision about its timeout, `KILL QUERY`, and `max_execution_time`; see the 2026-11-27 note.
- Related: `txn-metadata-store-noexcept-class-fix` covers the same retry-later reaching synchronous callers.
- Provenance: `BACKLOG/ref-protocol.md#cas-transient-lease-fence-surfaces-to-clients`. Verified 2026-09-26 against `b1c34d03479` and `0dbbd797792`: no wait-for-remount path existed.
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

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970: a wait for the remount on a query thread is a wait, and under the rule in `Backend/CasOwner.h` a query's stop never ends a wait; only background owners do, through `Cas::waitStoppable`. If this task chooses a wait, it must also choose whether `KILL QUERY` and `max_execution_time` end it, and say so against that rule. Mount renewal and remount themselves are outside every owner stop.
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

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б7, gate G6: writes survive storage stalls).
What a user meets: During a 10-20 s storage stall `CREATE`/`INSERT` fail with code 210 ("gave up at the lease deadline", "no lease budget") although the store is alive. A write fails at once when less of the mount lease remains than the next request needs, even if renewal is in progress and the mount would survive. The default lease is 40 s and the request window 120 s, so a two-minute fault has no margin.
Trigger and evidence: Observed: 12 h stand (b) 2026-11-21: 66 failed `CREATE`/`CLONE AS`, 28 of them with those messages, mostly without a single attempt; stand 2026-11-19, 30 min: 1,069 failed `CREATE` behind 10 s renewal delays; TSan CI: an 18 s process stall failed an `INSERT` (CAS-446); issue #2343: RustFS did not answer GET for 90-100 s, code 210. Plain MergeTree on S3 would wait such delays out with retries. Side effect: every aborted `CREATE` leaves a permanent catalog row (MAJOR М2).
Workaround today: Retry on the client; a longer lease lowers failures at the cost of a slower takeover after a crash.
This task's part: Decide whether a query that hits a transient lease fence waits for the remount instead of failing. Other tasks of the item: CAS-405, CAS-405.2, CAS-446.
Needs: Owner decision (CAS-405 question 3; CAS-185).
---
<!-- COMMENTS:END -->
