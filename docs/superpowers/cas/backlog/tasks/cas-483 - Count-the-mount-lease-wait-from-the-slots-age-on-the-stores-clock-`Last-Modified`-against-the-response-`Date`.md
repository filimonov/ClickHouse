---
id: CAS-483
title: "Use the store clock to reduce the mount lease wait"
status: To Do
assignee: []
created_date: '2026-11-13 16:28'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:lease'
  - 'origin:owner'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
dependencies: []
priority: medium
type: design
ordinal: 588000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A restart waits for the full lease observation even when the old lease is already old.

**Example.** A server down for hours still waits about 47 s with the default 40 s lease.

**Goal.** Credit safely established slot age toward the observation wait.

**Details.**
- Owner idea (2026-11-13). Today a starting server waits the full observation threshold from its own first sighting of the slot token, whatever the slot's age: a lease that ended hours ago still costs the full wait (about 135 s at the 120 s lease). Both timestamps of one GET of the mount slot come from the store: the object's Last-Modified and the response's Date; their difference is the age of the last renewal on the store's clock.
- The holder counts its lease from the start of that renewal, before the write lands, so the proposal assumes the store-side age is never larger than what the holder itself has counted. This requires a proven store clock bound; waiting 'threshold minus age' is conservative.
- No clock is compared between two processes.
- Covers: a server down for longer than the lease (wait about 0), supervisor restart loops (only the remainder), on any file system including overlayfs.
- Does not cover: a restart seconds after a kill (the lease is still valid by every clock); that is CAS-482.
- To check: Last-Modified has 1 s resolution (margin); multi-node self-hosted stores (MinIO, RustFS) may stamp Date and Last-Modified on nodes with skewed clocks (margin or a setting); clock rate difference between store and holder (the existing 1.05 factor); GCS through the S3 API.
- Small: one read that already happens plus arithmetic; needs its own short spec and the mount observation model.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-17: The default mount lease is 40 s since PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit feb86da1f4a (30 s -> 120 s -> 40 s). Earlier notes that name 120 s no longer describe the default. At 40 s a restart after a kill waits about 47 s. The earlier note gave a 14 s write window; current configuration documentation derives 24 s from the start of the last successful renewal (`40 - 16`).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/*.cpp and Backend/CasProbe.cpp: no use of Last-Modified or the response Date in the mount observation (grep empty), so the wait is still counted from the first sighting of the token. Changes: type unset -> design: the task says it needs its own short spec and the mount observation model first. Links: related CAS-482 (restart seconds after a kill, not covered here). Pointers stale: description assumes a 120 s lease (default now 40 s, feb86da1f4a).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 4–7 d for one provider.
Assessment: size M, estimate 4–7 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Specify which stores can supply a defensible lower bound on age before crediting the time toward a mount reclaim.
Finding: The first-sighting wait remains. Safe age credit requires qualified store clocks and same-GET metadata through CAS.
Remaining work: Specify a provider-qualified bound on clock offset across nodes, forward clock steps, timestamp quantization and relative clock rate. A response from one GET can still combine times produced by different nodes. Prove that object modification time cannot precede the renewal attempt that produced the returned token beyond the chosen bound.
Links: CAS-482 covers fresh hard restart and its local witness is shelved. CAS-480 covers test-side restart budgets. No hard backlog dependency or downstream blocker found. Gather provider evidence before any implementation.
Owner questions: 1. Should the first release enable age credit only for explicitly qualified native endpoints, expose an opt-in with a deployment clock contract, or defer until a provider guarantee is available?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-483
---
<!-- COMMENTS:END -->
