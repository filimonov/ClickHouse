---
id: CAS-96
title: Pass the measurement window to the soak dump
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
references:
  - utils/ca-soak/scenarios/framework/cluster_boot.py
  - utils/ca-soak/scripts/predown_dump.sh
priority: low
type: chore
ordinal: 134000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Pass each scenario’s measurement window to its diagnostic dump.

**Why.** A whole-lifetime aggregate can include work outside the interval being measured.

**Goal.** Record and apply the window, including for S23.

**Details.**
- `predown_dump.sh` accepts `--from/--to` and applies them as a `${WINDOW}` clause to every trace, `part_log` and `cas_log` query (`utils/ca-soak/scripts/predown_dump.sh:38-55`). `cluster_boot.predown_dump` (`utils/ca-soak/scenarios/framework/cluster_boot.py:255`) passes only the label (`:271`), so every dump aggregates the whole server lifetime. S23's `Real` aggregate was full of setup-phase CAS write frames that could not be attributed to the idle minutes.
- Provenance: BACKLOG/performance.md#s23-idle-rss-growth item 3. Verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A scenario card can pass its measurement window and the dump's `manifest.txt` records that window
- [x] #2 S23 passes its idle window, and its `Memory` aggregate contains only samples from inside it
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
First recorded: 2026-09-26 (27654231df2, by 's23-idle-rss-growth item 3')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: scenarios/framework/cluster_boot.py:287 predown_dump(label, *, log_fn, timeout) has no window argument. Changes: label quick-win. Pointers stale: cluster_boot.py:255/:271 moved to :287.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 5–8 h.
Assessment: size XS -> S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: do now: Add a per-variant S23 evidence dump with explicit bounds and the endpoints of the stand it measured.
Finding: S23 measures 2, 1 and 10 servers. Saved dumps lack bounds and the legacy node list reaches only ch1 and ch2.
Remaining work: Extend `cluster_boot.predown_dump` with an optional validated window and explicit node targets, forwarding argv elements separately. Capture a start at the idle measurement, an end immediately after the last measurement and before `standard_end`, and emit a uniquely labelled bounded dump for each S23 variant before reset.
Links: No prerequisite. Unblocks the idle allocation attribution in CAS-97. CAS-309 already supplies the variant loop. CAS-219 can reuse the window for capped Information-level rows. CAS-507 overlaps harness delivery.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-96
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. S23 passes its idle window; the run 20261223T040610 has it in each `manifest.txt`, and the `trace_log` queries filter by it.
<!-- SECTION:FINAL_SUMMARY:END -->
