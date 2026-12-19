---
id: CAS-248
title: Count CAS retry-later failures
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:high'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
  - src/Common/ProfileEvents.cpp
priority: medium
type: enhancement
ordinal: 313000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Rate-limited warnings do not show how often CAS asks callers to retry.

**Example.** Many refusals can produce only one warning in 30 seconds.

**Goal.** Expose a counter with a clear counting unit and a named operator-facing reader.

**Details.**
- `throwCasWriteRetryLater` and `makeCasWriteRetryLaterExceptionPtr` (`CA/Backend/CasRequests.cpp:92-100`) only call `logCasWriteRetryLater` (`:85-89`), a `LogSeriesLimiter`-gated warning keyed on the logger name, so one line per 30 s prints however many writes are refused.
  The original review counted about 80 call sites (54 in `CasRefLedger.cpp`, 11 in `CasPartWriteTxn.cpp`). `CASRequestGaveUp` (`CasRequests.cpp:798`) counts only engine give-ups, not the ledger, catalog or write-transaction refusals.
  Write contention therefore cannot be trended or alerted on.
  Count helper invocations, including reads, once per shared failure.
  The newer `throwCasRequestRetryLater` has its own limiter (`CasRequests.cpp:110-114`); decide whether the aggregate includes it; the event must name its reader per the CAS-2 rule.
  The sibling "GC stopped vs not leader" gap is CAS-1.
- Provenance: BACKLOG/docs-and-cleanup.md#retry-later-no-profile-event (umbrella review M13); related CAS-2 (event rule), CAS-50 (error context).
  Verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each invocation of either retry-later helper increments one `ProfileEvents` counter, including reads and shared failures
- [ ] #2 A gtest drives one ledger and one write-transaction retry-later path and asserts the counter
- [ ] #3 The event description names the alert or dashboard that reads it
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
First recorded: 2026-08-21 (3c7cd13190e, by 'retry-later-no-profile-event')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 adds retry-later throw sites that the counter must cover: `throwDidNotConverge` (the count caps on decisions, catalog submissions and recovery walks) and `throwUnresolved` (a sent write whose outcome stays unknown). A label per stop reason (window, count cap, lease, unresolved, owner stop) is now cheap, since each exit is a distinct site.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit a09adb19ae81 ("Count CAS retry-later errors in the CASRetryLater event"); not pushed yet. Spec and reviews: tmp/stab/batch-01/.

The base has it: the `CASRetryLater` event at `ProfileEvents.cpp:899`, added by `12839ffad898` (PR 3122). Source commit `3d9a133f3688` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasRequests.cpp:88-110: logCasWriteRetryLater is a LogSeriesLimiter warning (1 per 30 s) and throwCasWriteRetryLater / makeCasWriteRetryLaterExceptionPtr call only it, no ProfileEvents increment. Changes: impact:operability; label quick-win. Pointers stale: CasRequests.cpp:85-100 is now :88-110; CASRequestGaveUp at :798 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the two named helpers classify errors once, while one shared error can reach several callers and other retryable paths bypass them.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Count retry-later failures classified by the two named helpers and define the batch and read semantics in the acceptance criteria.
Finding: One helper-created error can reach many waiters, and exhausted reads use the same helper. Define the counter unit first.
Remaining work: Define the unit as one invocation of either named helper, including reads, with one count for a shared ledger failure. Add the event at the shared reporting entry in `CasRequests.cpp`, outside the limiter decision, and register it in `src/Common/ProfileEvents.cpp` beside the request events. Name a concrete reader in the description.
Links: No hard dependency. Coordinate the reader and name with CAS-2. CAS-206 criterion 3 can share the parity test. CAS-50 owns transport message context. CAS-1 is adjacent monitoring work. The helper-scoped patch is a stabilization candidate.
Owner questions: 1. Should the operator rate count classifications (one per shared batch failure, recommended) or caller-visible failed operations (one per waiter and a separate audit of all delivery paths)?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-248
---
<!-- COMMENTS:END -->
