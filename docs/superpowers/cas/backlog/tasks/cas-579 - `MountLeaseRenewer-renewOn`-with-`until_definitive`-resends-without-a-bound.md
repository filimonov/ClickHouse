---
id: CAS-579
title: "Bound definitive mount lease renewal retries"
status: To Do
assignee: []
created_date: '2026-11-28 18:21'
labels:
  - 'user-impact:medium'
  - 'origin:review'
  - 'confidence:solid'
dependencies: []
priority: low
type: bug
ordinal: 684000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A mount lease renewal can repeatedly resend after the store refuses it.

**Example.** Repeated HTTP 412 replies with the same lease body can cause roughly one retry per second.

**Goal.** Stop safely after a bounded number of decisions or the confirmed lease deadline.

**Details.**
- While the store answers 412 and a read shows our own token and body, the loop resends about once a second and ends only on a lost admission or liveness.
- Not shown on a real store.
- Proposed: end as terminal after `kCasMaxDecisions` such observations in a row or once the confirmed lease deadline has passed (about 10 lines and a test).
- Source: audit master/tmp/ci-2974/AUDIT-cas-probes.md and reviews master/tmp/ci-2974/FIX-REVIEW-astra-r{1,2,3,4}.md (branch fix/antalya-26.8/cas-conflict-retry-fresh-read).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
