---
id: CAS-227
title: Give each TLA run its own metadata directory
status: Done
assignee: []
created_date: '2026-07-30'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - docs/superpowers/models/run_tlc.sh
  - docs/superpowers/models/run_b140danglemerge.sh
  - docs/superpowers/models/README.md
documentation:
  - docs/superpowers/models/2026-07-30-empty-set-survey.md
priority: low
type: chore
ordinal: 285000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Concurrent model-checking runs can corrupt each other’s results.

**Why.** A shared directory made `CaB140DangleMerge` fail until it ran cleanly.

**Goal.** Isolate every run and document the model conventions.

**Details.**

- Two overlapping TLC runs sharing a metadir corrupt each other: `CaB140DangleMerge`'s `m_merged` config went red that way and passed on a clean metadir (20692441 states, 9 s). `run_tlc.sh:74` and `run_ebo.sh:40` now derive a unique `run_id`, but about 18 runners still build a static path, including the incident's own `run_b140danglemerge.sh:29`, `run_gclease.sh:27`, `run_mount.sh:158`, `run_refcatalog.sh:96`. `models/README.md` states neither this convention nor the explicit-`ASSUME` rule for empty entity sets that `CaBuildRootPrecommit` follows.
- Provenance: BACKLOG/testing-and-ci.md#tla-runner-static-metadir (source's 'mostly fixed' is wrong) and #empty-set-survey-residues (README convention); verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Every `docs/superpowers/models/run_*.sh` uses a per-invocation metadir, preferably from one shared helper
- [x] #2 `models/README.md` states the metadir rule and the explicit-`ASSUME` rule for empty entity sets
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
First recorded: 2026-07-30 (d0d73d46835, by 'empty-set-survey-residues')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: run_tlc.sh:83 derives `tlc-meta-${run_id}-${name}`; run_gclease.sh:27 and run_b140danglemerge.sh:29 still use `tlc-meta-${MODULE}-${name}` (static); models/README.md has no metadir or explicit-ASSUME convention (grep). Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–12 h + TLC.
Assessment: size S -> M, estimate 7–12 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Isolate state, logs and generated inputs together in the model tooling, then publish the precise empty-domain rule.
Finding: 18 of 35 runners use static metadirs. Two others can collide via RUN_ID. Logs and generated configs also need isolation.
Remaining work: Add one shell helper that reserves a suite directory atomically under the selected scratch/output parent and fails if allocation fails. Put per-row metadata, logs and generated configs inside it, with separate coverage/companion row paths. Preserve existing output-parent knobs, treat a caller run label as descriptive, and print the actual allocated artifact path. Preserve config selection, timeouts, checker pinning and exact expected verdicts.
Links: No hard prerequisite. CAS-228 supplies the valid-empty-domain example. CAS-216 and CAS-63 address separate soak harness concerns. Keep the shared model tooling change in its own review outside the product stabilization PR.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-227
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, Every TLA runner takes its own metadata directory from the shared helper `tlc_run_dir.sh`; `models/README.md` has both rules. Five runners were run with it, all exit 0.
<!-- SECTION:FINAL_SUMMARY:END -->
