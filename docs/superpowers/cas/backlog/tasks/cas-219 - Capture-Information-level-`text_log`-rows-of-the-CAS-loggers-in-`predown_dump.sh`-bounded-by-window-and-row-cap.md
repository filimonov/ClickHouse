---
id: CAS-219
title: Keep bounded CAS information logs from soak runs
status: Done
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - utils/ca-soak/scripts/predown_dump.sh
documentation:
  - docs/superpowers/cas/2026-08-03-stage-b-RESULTS.md
priority: low
type: chore
ordinal: 277000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The soak teardown dump omits information-level CAS log messages.

**Why.** The Stage-B dump lost the GC message explaining why destructive work was suppressed.

**Goal.** Keep relevant messages within a recorded time window and row limit.

**Details.**
- `predown_dump.sh` extracts only error-shaped `text_log` rows (`utils/ca-soak/scripts/predown_dump.sh:164-177`). In the Stage-B soak the GC round's Information line explaining why destructive work was suppressed was lost at teardown; only the structured phase rows survived. An unbounded dump would become the next oversized artifact, so bound it.
- Provenance: BACKLOG/testing-and-ci.md#soak-predown-textlog-scope; verified 2026-09-26 against 8b87aa15d21. Related: CAS-96 (window).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The dump contains Information-level rows from the CAS loggers inside the scenario window, capped by a row limit
- [x] #2 The cap and window are recorded in the dump's `manifest.txt`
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
First recorded: 2026-08-04 (3039d720dcf, by 'soak-predown-textlog-scope')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scripts/predown_dump.sh:164-177 still selects only level IN ('Error','Fatal') from system.text_log (shape roll-up, LIMIT 200); no Information-level query in the script.. Changes: impact:operability; label quick-win. Pointers stale: same lines as cited..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 4–7 h after CAS-96.
Assessment: size XS -> S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: schedule: Add the capped detail extract alongside CAS-96's window plumbing so normal scenario runs produce attributable artifacts.
Finding: A Cas% filter misses scheduled GC. The dump exports error shapes, and its normal callers pass no window.
Remaining work: Add a per-node Information extract with an explicit audited logger selector covering the dynamic GC suffix, scoped/static GC names and CAS metadata/pool names. Use the scenario's validated two-sided window and the measured stand endpoints from CAS-96. Bind those to the specimen being dumped, since reset is called by the next card.
Links: CAS-96 is required for automatically windowed scenario acceptance. The shell extract can land with its explicit window interface first. CAS-315 concerns CI log export, and CAS-507 concerns harness delivery.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-219
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. `predown_dump.sh` writes the `Information` rows of the CAS loggers inside the window, at most 20000 per node; the window and the cap are in `manifest.txt`. Checked on `ch1` during S40.
<!-- SECTION:FINAL_SUMMARY:END -->
