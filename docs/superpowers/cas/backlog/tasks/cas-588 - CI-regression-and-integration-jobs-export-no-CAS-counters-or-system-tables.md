---
id: CAS-588
title: "Export CAS diagnostics from CI jobs"
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
labels:
  - 'user-impact:none'
dependencies: []
priority: medium
ordinal: 693000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Export CAS counters and system tables from regression and integration jobs.

**Why.** CI artifacts cannot answer whether retry policy reduced lost conditional writes.

**Goal.** Make the relevant metrics available for CI analysis.

**Details.**
- A question like 'did the retry policy reduce lost conditional writes' cannot be answered from CI: no job exports CAS `ProfileEvents`, `system.cas_log`, `blob_storage_log` or `query_log`, successful conditional writes are logged only at sampled trace level, and no counter measures time slept in conflict backoff (tmp/ci-2970/metrics/REPORT.md).
- Add the CAS system tables and a `ProfileEvents` dump to the artifacts of the regression `cas_*` jobs and the integration `test_cas_*` jobs, and a counter for backoff sleep (see CAS-70.2).
- Related: CAS-85, CAS-321.2 (stateless lanes).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
