---
id: CAS-307
title: "Explain the three historical S06 failures"
status: To Do
assignee: []
created_date: '2026-09-26 14:36'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/RUN_HISTORY.md
  - utils/ca-soak/scenarios/cards/s06_s08_manifest_parts.py
priority: low
type: task
ordinal: 386000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Three old S06 failures still lack a recorded cause.

**Why.** A report failed `scan issues no manifest HEAD` while showing `CASManifestHead=0`, the expected value.

**Goal.** Record the evidence for each failure, or explicitly say its cause is unconfirmed.

**Details.**
- Historically, S06's newest `RUN_HISTORY.md` rows were red with no recorded cause: 2026-09-02 23:41 (d4d067291156) and 2026-09-03 00:13 and 00:23 (8b26f0872b0d), rows 714-717. A pass at 00:22 on the same sha sits between them. The run reports (`runs/20260903T002301_S06_seed1/report.md`) fail only "scan issues no manifest HEAD", while printing `CASManifestHead=0` against an expected `== 0`. All three runs predate 36789e7bbe0 ("S06 fences the reader path", 2026-09-03 02:24 +0200), which reworked this verdict (`utils/ca-soak/scenarios/cards/s06_s08_manifest_parts.py:320-326`). They are most likely failing-first runs made while that card change was being written. That historical review found no S06 run after that commit. Later dev and ci runs passed on 2026-11-19 (`RUN_HISTORY.md:643,651,697,711`). Under the no-known-reds rule, this row must be closed by a rerun or a root cause.
- Provenance: utils/ca-soak/scenarios/RUN_HISTORY.md:714-717 (no BACKLOG.md entry records them); related earlier S06 records BACKLOG.md#S06-20260705T215757-1 and #S06-20260705T220753-1 are run records. Verified 2026-09-26 against 66087be0ffb (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S06 has a `RUN_HISTORY.md` row at or after 36789e7bbe0 with pass or fail
- [ ] #2 The three September reds carry a one-line cause in `RUN_HISTORY.md` (card authoring or a real defect with a linked task)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: utils/ca-soak/scenarios/RUN_HISTORY.md: S06 passes after 36789e7bbe0 (lines 643, 651, 697 dev; 711 ci, all b92bd24789c9, 2026-11-19). AC#1 met. The three September reds are no longer in the file (no 2026-09 rows at all).. Changes: impact:operability. Pointers stale: RUN_HISTORY.md rows 714-717 no longer exist.. Would settle it: AC#2 (one-line cause for the three September reds) cannot be met if the rows were dropped from RUN_HISTORY.md; owner should confirm that is intended and close..
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the post-fence runs meet AC1, while AC2 still needs a historical disposition.
Size: S -> XS (label updated). Estimate: 30–45 min.
Assessment: size S -> XS, estimate 30–45 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Reduce it to recording the September failures with the confidence the archived evidence supports.
Finding: November passes meet AC1. A documented comparator flip explains the signature, but the three September runs lack attribution.
Remaining work: Find the original reports or authoring notes if retained and annotate each run ID at `RUN_HISTORY.md` or in its referenced backlog history. If evidence is gone, record that the historical cause is unconfirmed and cite the known comparator flip and November control. No product code, format, or test changes needed for this remainder. Preserve the tagged-query attribution and retention fence.
Links: No dependency or unblocker. CAS-104 uses the same wide-part card family for a separate merge measurement. The remainder is a harness history edit, outside a product stabilization commit.
Owner questions: 1. If the original run artifacts are unavailable, should history record all three as unconfirmed suspected authoring runs, or should the archival requirement be waived with the November evidence cited?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-307
---
<!-- COMMENTS:END -->
