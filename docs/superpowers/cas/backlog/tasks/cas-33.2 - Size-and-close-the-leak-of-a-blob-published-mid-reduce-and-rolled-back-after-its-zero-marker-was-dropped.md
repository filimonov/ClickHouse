---
id: CAS-33.2
title: "Measure blobs stranded by a rolled-back publication"
status: To Do
assignee: []
created_date: '2026-09-04'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:on-s3-format'
  - 'confidence:plausible'
  - 'needs:measurement'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasBlobInDegree.cpp
documentation:
  - docs/superpowers/worklogs/2026-09-03-cas-gc-head-read-ahead-consult.md
parent_task_id: CAS-33
priority: low
type: bug
ordinal: 42000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A rolled-back publication may leave an unused blob that GC does not revisit. The frequency is unknown.

**Example.** A blob can arrive after the cleanup check and lose its zero marker before rollback.

**Goal.** Measure this case and choose a safe way to reclaim it.

**Details.**
- A blob absent at its condemn `HEAD` but present when the merge closes it is not condemned that round, and its zero marker is per-generation and dropped on carry (`CA/Gc/CasBlobInDegree.cpp:106`).
- For ordinary garbage this is correct: present at the merge implies a publisher and an edge.
- The residue is a publication that lands mid-phase and then rolls back: no edge, never revisited until a rebuild.
- The HEAD read-ahead widens the window but did not open the class.
- Not sized.
- The fix is a carried marker (run format change, decision-4) or a sweep, not a change in the fold.
- Provenance: BACKLOG/gc.md#gc-reduce-zero-marker-dropped-on-carry; verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A measurement on a soak or a test harness gives how often the shape occurs per round
- [ ] #2 Either a fix lands with a test that shows the rolled-back body reclaimed, or the owner defers it to the R4 reclaimer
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
First recorded: 2026-09-04 (cd518660419, by 'gc-reduce-zero-marker-dropped-on-carry')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Gc/CasBlobInDegree.cpp:62 and :76 still state zero markers are per-generation and dropped on carry. Changes: none. Pointers stale: CasBlobInDegree.cpp:106 moved to :62/:76. Would settle it: no measurement of the shape's frequency and no check whether blob intents (rows.zero path in previewDeletes) now cover the rolled-back publication.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: a normal post-upload rollback supplies another touch, so the remaining hypothesis needs publication later than the last usable removal or sweep observation.
Size: M (unchanged). Estimate: 2–3 days triage.
Assessment: size M, estimate 2–3 days (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Measure and reproduce late materialization after the final actionable touch before choosing a reclaimer.
Finding: Normal rollback touches the blob again. The open case is a write that lands after the last actionable touch.
Remaining work: Add a deterministic round fixture with a real staged manifest and durable precommit. First park an ordinary upload past an absent decision, complete it, then abandon and verify a second touch and eventual exact body absence. Next model a sent request whose response is lost and whose body lands after rollback or a fenced successor's exact removal, including after post-CAS manifest cleanup.
Links: Child of CAS-33. CAS-33.3 is the natural destination for a body with no remaining evidence. CAS-33.1 covers an independent stale-positive shape, and CAS-504 is the existing touched-pending safety rule. The fixture and measurement can be isolated.
Owner questions: 1. If the confirmed residual needs durable nomination, should this task move to the R4 registry or target a separately proven publication-settlement fix?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-33.2
---
<!-- COMMENTS:END -->
