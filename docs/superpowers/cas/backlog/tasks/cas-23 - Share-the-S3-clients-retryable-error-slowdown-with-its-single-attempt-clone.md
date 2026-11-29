---
id: CAS-23
title: "Share S3 throttling feedback between the CAS clients"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'upstream:unverified'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1w'
dependencies: []
references:
  - src/IO/S3/Client.h
  - src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp
  - docs/superpowers/cas/2031-triage.md#cas-119
priority: low
type: upstream
ordinal: 29000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A store under load can receive more retries than necessary. The two S3 clients keep separate slowdown state.

**Example.** One client sees a `503`, but the other can send another request without that delay.

**Goal.** Share throttling feedback between the base client and its single-attempt clone. Keep retries bounded.

**Details.**
- Each `S3::Client` owns its `next_time_to_retry_after_retryable_error` (`src/IO/S3/Client.h:364`).
- The single-attempt clone that CAS conditional writes use (`S3ObjectStorage::getSingleAttemptClient`, `S3ObjectStorage.cpp:1212`) gets its own copy, so a store-wide 503 seen by one does not pace the other.
- Not a correctness issue: outcomes stay `Unresolved`, not `Committed`, and retries are bounded.
- The other residual of this source item (no jitter) is fixed: `Retry::backoff` is full jitter since `6726575e665`.
- Adjacent: audit F26 (GC LIST bursts correlate with throttling).
- Provenance: BACKLOG/performance.md#conditional-write-retry-pacing-and-jitter residual (2) (2031-triage CAS-119). Related: ref-protocol.md [timeout-retry RFC residuals]. Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A 503 on either client delays the next request of both, verified by a test that shares the slowdown state
- [ ] #2 The change is a minimal, portable patch to `src/IO/S3` suitable for upstreaming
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
First recorded: 2026-08-21 (b9a1774ba4e, by 'conditional-write-retry-pacing-and-jitter')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:18
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/IO/S3/Client.h:364 still a per-client mutable std::atomic<UInt64>, used at Client.cpp:980-1001; not a shared state. Changes: none. Pointers stale: none. Upstream: unverified.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: sharing the atomic alone satisfies only one direction, and current slowdown does not cover every verb or the CAS admission bound.
Size: S -> M (label updated). Estimate: 3–4.5 days + CI.
Assessment: size S -> M, estimate 3–4.5 days (bucket 1w), complexity medium, risk low -> high, certainty high.
Recommendation: rewrite the task: Specify bidirectional throttling feedback and budget-aware pacing, with a distinct upstreamable change for clone state.
Finding: The clone never publishes a slowdown. Sharing a timestamp can add a wait after CAS has reserved lease room.
Remaining work: Define the sharing scope and contributing answers. Start with one shared monotonic deadline scoped to the base and explicitly opted-in same-route clones. Update it when a qualifying response completes, even when the strategy refuses a second send. Keep delay calculation separate from the no-retry strategy and keep unrelated override clients isolated. Preserve `412` handling, the attempt count and exact settlement.
Links: CAS-169 overlaps status classification and measurement. CAS-405.6 supplies the request-window contract. No hard backlog prerequisite. Separate the generic sharing primitive from the CAS rollout for review.
Owner questions: 1. Should the first release pace only currently wrapped verbs, or also GET/HEAD? Use the wrapped verbs first and qualify reads separately. 2. Should contributing answers include all retryable failures or explicit provider throttles only?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-23
---
<!-- COMMENTS:END -->
