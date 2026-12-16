---
id: CAS-639
title: Test and tune the alerts of the CAS monitoring kit
status: To Do
assignee: []
created_date: '2026-12-16 17:17'
labels:
  - 'area:observability'
dependencies: []
priority: medium
ordinal: 740000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`utils/cas-monitoring`: 7 rules have no promtool case, threshold mutations pass, nothing runs in CI. `CasFsckProblem` clears at a restart, `CasMountsFencedByGC` fires on a hard kill, `CasGcSuccessStale` flaps, `CasConnectFailures` pages after two failures, a rebuild fires paging alerts, `CasPoolMemberMissing` has pool size 3 fixed. Finding D15.

Source: review of pull requests 3121-3144 (2026-12-16), list `tmp/intro/recheck/OPEN-FINDINGS.md` and reports beside it. Owner rule of 2026-12-16: only defects that can hit a user are fixed in the pull requests; refactoring and rare corner cases wait here.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
