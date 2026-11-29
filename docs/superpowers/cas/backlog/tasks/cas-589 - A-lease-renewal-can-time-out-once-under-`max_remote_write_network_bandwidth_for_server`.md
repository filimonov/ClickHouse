---
id: CAS-589
title: "Investigate slow lease renewals under a write limit"
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
labels:
  - 'user-impact:medium'
dependencies: []
priority: low
ordinal: 694000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A lease renewal can take several seconds under a server-wide write limit.

**Example.** A 336-byte renewal took 3 to 16 seconds and recovered on its first retry.

**Goal.** Find the cause and prevent repeated timeouts from refusing disk work.

**Details.**
- On the shaped stand with a server-wide write limit, the renewal PUT of the 336-byte mount object took 3 to 16 s several times and recovered on its first retry (tmp/soak-2970/guard/REPORT.md; LEDGER 2026-11-27 22:47).
- Renewals are not paced by the upload guard (the throttler counter does not move while a mount renews idle), so the cause is unproven: link saturation by paced bodies, the store's 503 answers, or the proxy.
- Measure first; a renewal that keeps timing out would refuse work on the disk.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
