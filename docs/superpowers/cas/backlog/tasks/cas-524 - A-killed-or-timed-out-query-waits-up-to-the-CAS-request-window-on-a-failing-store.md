---
id: CAS-524
title: >-
  A killed query on a stalled store ends only when its current request attempt
  ends (up to about 30 s); a dead client is not noticed
status: To Do
assignee: []
created_date: '2026-11-23 01:06'
updated_date: '2026-11-29 21:58'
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

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 covers the engine retry loops that the 2026-11-23 measurement did not reach: after a failed attempt a killed query's retry is not sent, and the pause before a retry notices the stop within 200 ms (`sleepUnlessQueryStops`, `kOwnerStopSlice`). It does not change what was measured: an attempt in flight is never interrupted (`docs/en/antalya/cas/operations/troubleshooting.md#stopping-cas-work`), so the 26.6 s after a kill during a stall stays; that bound belongs to CAS-343. A dead client is not addressed.

2026-11-29: the in-body part is cut by the upload guard (https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29)). The stalled attempt in flight stays with CAS-343.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: measurement-20261123
created: 2026-11-23 04:54
---
Measurement 2026-11-23 (local two-server stand, store paused with docker pause, binary of 06a7be5aa58; report tmp/intents/measure/c524/RESULT.md). THE CODE-READING CLAIM IN THIS TASK'S DESCRIPTION IS NOT CONFIRMED: a kill and a time limit DO take effect, through throwIfKilled called from S3::Client::doRequest, but only when the stalled attempt ends. Numbers (3 repetitions each): SELECT killed 5 s after start: ends 26.6 s after the kill with QUERY_WAS_CANCELLED (394); the end is fixed at start + 31.6 s whatever the kill time (kill at start + 20 s: 11.6 s). max_execution_time = 5: ends 26.6 s after the limit with TIMEOUT_EXCEEDED (159). KILL QUERY SYNC takes the same 26.7 s; ASYNC returns at once. INSERT killed 5 s after the pause: 28.7 s, code 394; an INSERT never killed ends by itself at 29.6 s with code 210 (part-manifest PUT UNCERTAIN by the lease deadline). Store returning 10 s after the kill: the query ends at once as cancelled, no rows. Control on a healthy store: a kill takes 0.1 s. What IS wrong: (1) up to about 30 s between a kill or time limit and the query's end during a stall (the length of one attempt; which setting gives the 30 s was not traced); (2) a client killed by SIGKILL is not noticed: the query stays in system.processes until the store returns (148 s and 395 s observed); (3) a SELECT never killed was still running at 398 s: the 120 s request window did not bound it (its data reads do not go through the CAS request engine's window); (4) during the stall a read of ANOTHER CAS table hung 20 s; the stuck query held 21-23 threads. Not reached by this run: the CAS engine's own request loops (ref-log append, catalog, HEAD before PUT), where the original concern would apply; HTTP client disconnect.
---
<!-- COMMENTS:END -->
