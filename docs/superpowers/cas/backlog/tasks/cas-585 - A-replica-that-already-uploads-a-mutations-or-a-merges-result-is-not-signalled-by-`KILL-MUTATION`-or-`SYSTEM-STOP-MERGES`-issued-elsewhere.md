---
id: CAS-585
title: >-
  A replica that already uploads a mutation's or a merge's result is not
  signalled by `KILL MUTATION` or `SYSTEM STOP MERGES` issued elsewhere
status: To Do
assignee: []
created_date: '2026-11-29 21:59'
labels: []
dependencies: []
priority: medium
ordinal: 690000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
KILL MUTATION and SYSTEM STOP MERGES cancel on the server where they run. Another replica that is already uploading the same result keeps uploading to the end. Documented limit of PR 2974; no measurement on a two-replica stand yet (the acceptance stand has one replica per table). First step: measure on two replicas what the second replica does after KILL MUTATION (does the mutation's removal from Keeper cancel its running task, and when).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
