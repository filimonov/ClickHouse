---
id: CAS-580
title: Assess a stale settling read before a retry
status: Done
assignee: []
created_date: '2026-11-28 18:21'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:low'
  - 'origin:review'
  - 'confidence:solid'
dependencies: []
priority: low
type: enhancement
ordinal: 685000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A retry can use a settling read taken before a pause.

**Example.** A rival can change the key during the pause, causing one refused resend.

**Goal.** Assess whether a fresher read is worth its cost.

**Details.**
- After a transport fault with an unknown outcome the engine does a settling read, pauses up to 5 s, then resends the same bytes on the old precondition.
- No new decision is taken, so it cannot starve; a rival moving the key during the pause costs one refused resend.
- Moving the pause before the read delays the proof of a landed write (the common case) and needs a third request envelope in the reservation.
- Assess before changing; reviewers judged it acceptable as is.
- Source: audit master/tmp/ci-2974/AUDIT-cas-probes.md and reviews master/tmp/ci-2974/FIX-REVIEW-astra-r{1,2,3,4}.md (branch fix/antalya-26.8/cas-conflict-retry-fresh-read).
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
2026-12-23, checked at 65159a3eefb0. Accepted as is: a resend after an unknown outcome repeats the same bytes on the same precondition and takes no new decision, so a write by another server during the pause costs one refused resend.
<!-- SECTION:NOTES:END -->
