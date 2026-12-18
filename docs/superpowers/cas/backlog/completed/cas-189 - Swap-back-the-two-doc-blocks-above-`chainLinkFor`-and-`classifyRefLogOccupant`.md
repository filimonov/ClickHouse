---
id: CAS-189
title: Swap back the two doc blocks above `chainLinkFor` and `classifyRefLogOccupant`
status: Done
assignee: []
created_date: '2026-07-30'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:ref-ledger'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1h'
  - '26.6:out-by-freeze'
dependencies: []
references:
  - R/Pool/CasRefLedger.cpp
priority: low
type: docs
ordinal: 246000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The `mine | successor's seal | foreign` adjudication comment, which explains the narrow `catch` of `CORRUPTED_DATA`/`UNKNOWN_FORMAT_VERSION`, sits above `chainLinkFor` (`R/Pool/CasRefLedger.cpp:124-137`).
The `prev_epoch_seal` grammar comment, which explains `chainLinkFor`'s epoch comparison, sits above `classifyRefLogOccupant` (`:168-179`). Each block describes the other function.
Re-derive each block from its function's code rather than moving text blind.

Provenance: BACKLOG/ref-protocol.md#orphaned-adjudication-comment. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792 (comment at :124 on both).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each of the two functions carries the comment that describes its own code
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
First recorded: 2026-07-30 (95d974072c4, by 'ORPHANED-ADJUDICATION-COMMENT')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: obsolete (high). Evidence: chainLinkFor no longer exists under ContentAddressed/ (grep empty); the adjudication comment now sits at Pool/CasRefLedger.cpp:157-168 directly above ClassifiedOccupant/classifyRefLogOccupant (:180), which is the code it describes. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: obsolete -> rewrite (high), CHANGED: obsolete on intent HEAD and 26.8, but both swapped comments are present on the checked 26.6 ref.
Size: XS (unchanged). Estimate: 20–40 min.
Assessment: size XS, estimate 20–40 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Scope this comment-only fix to 26.6 if that line still accepts maintenance cleanups.
Finding: 26.8 replaced the backlink helper. The checked 26.6 ref still has both swapped comments.
Remaining work: On 26.6, reword and place the comments over their actual functions. Describe the first-slot and previous-epoch predicate, including that the live-table preview can reject an unusable link before create (`:2930–2953`) while real transaction construction uses the same helper (`:3578–3590`). Describe byte equality and the two absorbed errors over the classifier. Keep the code, on-store format, retry and fencing policy unchanged.
Links: No prerequisite or unblock. CAS-350 is related to the deposed-lane precheck. Suitable for a small 26.6-only stabilization commit if the owner wants it.
Owner questions: 1. Should 26.6 take this comment-only cleanup, or close the task as obsolete for the active delivery line?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-189
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Two code comments are swapped.
Exposure: Maintainers.
Fix: 20-40 min.
Effect on this task: This task is a 26.6-only comment fix with no remaining scope: candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
