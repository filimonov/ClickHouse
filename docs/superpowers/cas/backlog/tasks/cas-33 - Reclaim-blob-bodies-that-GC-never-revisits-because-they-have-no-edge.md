---
id: CAS-33
title: "Reclaim blobs that garbage collection no longer visits"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'confidence:plausible'
  - 'needs:spec'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G3'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasBlobInDegree.cpp
  - CA/Tools/CasFsck.cpp
priority: low
type: design
ordinal: 40000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some unused blobs may never be revisited by garbage collection. They continue to consume storage.

**Example.** One historical run retained 56 blobs for more than 1000 rounds.

**Goal.** Investigate each cause and reclaim confirmed debris without risking live data.

**Details.**
- Three suspected shapes can leave a blob body that no round examines again: an unmatched `-1` that no-ops against a `+1` (56 blobs, 104,755 bytes, flat over 1000+ rounds), a mid-reduce publication that rolls back after its zero marker was dropped on carry, and manifest-less blobs after a rebuild (R4 residual).
- All are retention, not loss; the historical text called all of them fsck `unaccounted`.
- Current detailed fsck can classify stale edges separately as `stale_edge`.
- Depending on the case, `cas-gc-rebuild` may repair accounting; it does not reclaim every manifest-less body.
- The subtasks size and fix each shape; a shared reclaimer (R4 registry) must not reopen the r5-finding-4 vector.
- Parent created by u01 to group three gc.md items of one class; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each subtask is closed or deferred by the owner
- [ ] #2 A soak's fsck `unaccounted` count drains to zero after load stops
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

Identifier trace: the earliest docs mention of `unaccounted` is 2026-07-03 (a626a12021e); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text only: umbrella over CAS-33.1/33.2/33.3, none of which is closed; no code lookup made. Changes: none. Would settle it: whether the three retention shapes still reproduce on the current branch (see the children).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the three shapes need distinct evidence, fsck now separates stale edges, and gen4 reclaims only positively nominated cases.
Size: L -> XL (label updated). Estimate: 2–4 days triage + 3–5 days design + 1–2 weeks implementation.
Assessment: size L -> XL, estimate 2–4 days (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Track ordering, late publication and true manifest-less retention independently, with an exact-key drain criterion for each.
Finding: Fsck splits stale edges from unaccounted. Orphan manifests and intents nominate work, but a bare body remains invisible.
Remaining work: For CAS-33.1, make a same-source tmp-fetch/precommit-removal test through ledger replay and GC, with seal and exact source-id inspection and a same-blob sibling control. Capture the order at the fold boundary and the adopted result. Keep unmatched removal idempotent and fix the producing order only if reproduced. For CAS-33.2, park a legal publisher after precommit or at conditional publication and force an absent decision read.
Links: CAS-33.1 and CAS-33.2 inform whether CAS-33.3 must cover their residuals. CAS-36/CAS-358 overlap manifest sweep authority, CAS-504 is the distinct touched-pending safety fix, and CAS-506 handles baseline recovery.
Owner questions: 1. Should R4 cover historical manifest-less bodies with an exclusive repair procedure, or only guarantee discovery for bodies written after a new registry version? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-33
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н5, gate G3: space is reclaimed as fast as it accumulates).
What a user meets: Leak of `stale_edge` blobs (issue #2659: 73 and 39 bodies after a replica pause on 26.6.4); it is not known whether it exists on 26.8.
Trigger and evidence: Observed twice on 26.6.4 (issue #2659); not tried on 26.8. No task links to the issue.
Workaround today: `cas-gc-rebuild` (which has its own problems, BLOCKER Б2).
This task's part: Reclaims blob bodies that GC never revisits because they have no edge. The assessment notes it is not linked to issue #2659.
Needs: An experiment: repeat the #2659 scenario on 26.8 and run `cas-fsck --detail`.
---
<!-- COMMENTS:END -->
