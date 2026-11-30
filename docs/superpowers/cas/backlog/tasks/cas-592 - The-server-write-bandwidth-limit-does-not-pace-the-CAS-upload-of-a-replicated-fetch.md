---
id: CAS-592
title: >-
  The server write bandwidth limit does not pace the CAS upload of a replicated
  fetch
status: To Do
assignee: []
created_date: '2026-11-30 09:53'
labels: []
dependencies: []
priority: medium
ordinal: 697000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** `max_remote_write_network_bandwidth_for_server` slows the uploads of inserts, merges, mutations and moves to a CAS disk, but not the upload of a part fetched from another replica.

**Example.** With a 4 MB/s server limit a 200 MB part fetched onto a CAS disk arrives in under 5 s; no `RemoteWriteThrottlerBytes` event is counted.

**Goal.** Know whether this is how upstream treats a fetch on any object-storage disk (a fetch has its own `max_replicated_fetches_network_bandwidth` for the download side), then either pace the fetch's upload with the server write throttler or document that a fetch is limited only by the fetch settings.

**Details.**
- Found 2026-11-30 while writing soak card S58 (the card paces with a TCP proxy instead). Evidence: tmp/soak-2970/all-scenarios/REPORT.md anomaly 1, logs/dev_S58_local.log.
- Not checked: the C++ path (which write settings and throttler the fetch's disk transaction gets), and the same case on a plain S3 disk.
- Matters for an operator who limits write bandwidth to protect a link: a replica catching up after downtime fetches many parts at full speed.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
