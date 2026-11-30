---
id: CAS-595
title: Measure the CAS manifest decode cache on a stand and decide its default size
status: To Do
assignee: []
created_date: '2026-11-30 21:38'
labels:
  - 'area:observability'
  - 'needs:measurement'
  - 'needs:decision'
  - 'risk:low'
  - 'user-impact:none'
dependencies:
  - CAS-452
priority: low
ordinal: 700000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Collect one day of hit, miss and eviction counts of the manifest decode cache on the otel.demo stand and decide whether the 128 MiB default of `manifest_decode_cache_bytes` stays.

**Why.** The default has evidence against it in the defaults review (CAS-297), and there was no counter to measure with. The counters are added by CAS-452.

**Goal.** A recorded measurement and a decision on the default, with the reason.

**Details.**
- Split from CAS-452 on 2026-12-01: CAS-452 keeps the counters (its criterion 1); its criterion 2 (the day of data and the decision) is this task.
- Depends on the build that carries the CAS-452 counters being deployed on the stand.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
