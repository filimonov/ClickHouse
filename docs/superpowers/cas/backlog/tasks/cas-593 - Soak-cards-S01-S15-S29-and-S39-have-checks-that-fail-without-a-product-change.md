---
id: CAS-593
title: >-
  Soak cards S01, S15, S29 and S39 have checks that fail without a product
  change
status: To Do
assignee: []
created_date: '2026-11-30 09:53'
labels: []
dependencies: []
priority: low
ordinal: 698000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Four soak cards fail in some runs on every binary tried: S29 and S01 on the memory growth check (growth is 0 or 77 to 305 MB depending on the server RSS when the card starts; S29 fails 2 of 3), S15 on the comparison of GC memory between one and two shards (1 of 6; gc_shards1 read 0.53 to 0.77 GB), S39 on a lease lost once while another stand loaded the host.

**Why.** A red card that is not a defect hides real regressions and costs a rerun each time.

**Goal.** Each check either measures against a stable baseline (warm-up before the first sample, a bound in absolute terms) or is removed.

**Details.**
- S29 fails and passes alike on the tree of pull request 2970 (`b13f95ba3b8`), on `1e04c91` and on `d07d70e`. The cause of the 200 to 300 MB peak was not looked for.
- The runs overlapped another stand on the same host; repeat on an idle host before changing a bound.
- Evidence: tmp/soak-2970/all-scenarios/REPORT.md (changed verdicts, anomalies 6 and 7).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
