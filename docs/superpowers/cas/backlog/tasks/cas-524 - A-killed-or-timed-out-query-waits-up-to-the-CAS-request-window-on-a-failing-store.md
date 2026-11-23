---
id: CAS-524
title: >-
  A killed or timed-out query waits up to the CAS request window on a failing
  store
status: To Do
assignee: []
created_date: '2026-11-23 01:06'
labels:
  - cas
  - needs-repro
dependencies: []
ordinal: 629000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Found while tracing CAS-523 (tmp/intents/stab/c523/SPEC.md), not observed live yet. The CAS request engine never checks the query's cancellation state: QUERY_WAS_CANCELLED, the query's TIMEOUT_EXCEEDED and ABORTED are never thrown on the request path, so a KILL QUERY or max_execution_time on a query whose CAS reads are failing and being retried takes effect only when the request window ends (120 s by default, ContentAddressedSettings.cpp:93). Needs: a reproduction (a store stall + KILL QUERY: how long until the query ends), then a decision on where the engine observes cancellation between attempts. Related: CAS-523 (memory-limit errors retried until the deadline), CAS-405 (store stall behaviour).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
