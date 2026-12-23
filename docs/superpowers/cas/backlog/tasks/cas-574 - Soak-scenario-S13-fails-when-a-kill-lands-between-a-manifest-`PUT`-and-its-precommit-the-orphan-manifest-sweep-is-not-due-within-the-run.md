---
id: CAS-574
title: Allow S13 time to sweep orphan manifests after a kill
status: Done
assignee: []
created_date: '2026-11-27 05:21'
updated_date: '2026-12-23 04:52'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:gc'
  - 'origin:soak'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - utils/ca-soak/scenarios/runs/20261127T045458_S13_seed20261127/report.md
  - tmp/soak-2970/LEDGER.md
priority: low
type: bug
ordinal: 679000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** S13 can report a leak before the scheduled orphan sweep is due.

**Why.** A 2026-11-27 run left two unreachable manifests at the end of a seven-minute run.

**Goal.** Wait for a post-kill sweep or distinguish bounded debris from a real leak.

**Details.**
- S13 (process loss during write and GC) fails its "no unbounded leftovers" verdict when a server is killed after it wrote a manifest body and before the precommit. The body has no ref-log record, so the successor's stale-precommit sweep cannot find it; it belongs to the orphan manifest sweep, which starts a new traversal `cas_orphan_manifest_sweep_interval_sec` (default 3600 s) after the last completed one. The scenario runs for about 7 minutes on a fresh pool: the first traversal completes at pool start, so the debris stays until the run ends.

- Observed 2026-11-27 on the PR 2970 build (seed 20261127): 2 unreachable manifests of writer epoch 1, builds 128 and 129; `cas_gc_log` shows `orphan_manifest_sweep_completed=1` at 04:55:36 UTC and `run_orphan_manifest_sweep=0` in every later round. `RUN_HISTORY.md` has the same signature on 2026-07-13 (`{'_manifests': 2}`). The window is tens of milliseconds per insert, so most runs pass.

- Not a product leak: the body is reclaimed by the next traversal.

- Fix direction (harness): run S13 with a short `cas_orphan_manifest_sweep_interval_sec` through the tuned-config override and drive GC until a traversal completes after the last kill, or classify never-precommitted manifests of a superseded writer epoch as bounded debris when the sweep is not yet due. Keep the hard failure for every other class.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 S13 passes when a kill lands between the manifest PUT and the precommit
- [x] #2 A manifest left after a completed post-kill traversal still fails the scenario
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
2026-11-30: S13 leaves 1 to 5 orphan manifests in 4 of 5 runs, alike on the build of pull request 2974 and on the build before it; S40 left 3 (2 on 2026-11-27); S38 left none this time. Evidence: tmp/soak-2970/all-scenarios/REPORT.md (run of 2026-11-30 on the head of pull request 2974).
<!-- SECTION:NOTES:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. S13 drives GC until three orphan manifest sweeps have ended after the last kill, then checks for leftovers. Five runs with the seed 20261127 passed. In runs 3 and 4 the sweep deleted 1 and 4 manifests that no precommit ever named. A manifest left after the sweeps still fails the scenario, by unit test.
<!-- SECTION:FINAL_SUMMARY:END -->
