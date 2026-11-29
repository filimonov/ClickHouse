---
id: CAS-165
title: "Investigate CAS background moves and strengthen the regression check"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:testing'
  - 'area:ci'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'theme:ci-stabilization'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2300'
priority: low
type: task
ordinal: 211000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A regression run recorded an empty move path without exposing its cause.

**Why.** One `MovePart` row had an empty `path_on_disk`; server logs were unavailable.

**Goal.** Identify the cause and make the regression check failed and completed moves.

**Details.**
- Current correction: the 2026-11-22 deep study says the local regression release already filters by UUID, and the archived space error was an insert failure. The empty move row still lacks an identified exception.
- Two `tiered_storage_cas` x86 scenarios were red on PR #2300 and sibling PR 2286:
- `background move/max move factor`: one `MovePart` row with empty `path_on_disk` among 16, a real move failure the test does   not gate on (its `system.part_log` query filters neither `error = 0` nor table uuid).
- `simple replication and moves`: `No space left on device` on the moving `jbod` disk; the deep study attributes this to an insert failure. aarch64 passed.
- Server exception text was unavailable (`_service_logs/` empty). Rerun
- `tiered_storage --only "/tiered storage/with cas/background move/*"` locally with server logs and read
- `part_log WHERE event_type = 'MovePart' AND error != 0`. The query hardening belongs in the regression-suite repository.

- Provenance: BACKLOG/mounts-and-lifecycle.md#tiered-storage-cas-move-silent-failure (from random/pr2300-ci-triage-20260902.md item 6, deleted); verified 2026-09-26: no local rerun recorded.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The failing move's server-side error is identified and filed as a CAS bug or explained
- [ ] #2 The regression query checks `error = 0` and the table uuid in the regression-suite repository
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
First recorded: 2026-09-26 (597753102a9, by 'tiered-storage-cas-move-silent-failure')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Task text only; the regression suite lives in a separate repository, and the task records no local rerun since 2026-09-26.. Changes: impact:operability. Would settle it: A local `tiered_storage --only "/tiered storage/with cas/background move/*"` run with server logs, or a green tiered_storage_cas CI report after 2026-09-26 showing the failure no longer reproduces..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the local regression release already has the UUID filter, the archived space error is an insert failure, and the original empty move row lacks an exception.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Finish the regression's attempt and completion checks independently of reproducing the two historical failures.
Finding: Local release has the UUID filter. Assert move errors separately. The archived JBOD error came from INSERT.
Remaining work: In the regression repo's `max_move_factor.py`, resolve the UUID by database and name and capture the five expected part identities with merges stopped. After placement, use bounded polling with `SYSTEM FLUSH LOGS`. Query `MovePart` by UUID with `error = 0` for destination checks and require results for every expected part on `external`, retaining the path and active-placement assertions.
Links: CAS-450 tracks suite qualification. CAS-116 shares the move path but measures production-scale migration. No prerequisite for the independent regression patch, which fits one stabilization commit in the regression repo.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-165
---
<!-- COMMENTS:END -->
