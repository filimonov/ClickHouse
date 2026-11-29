---
id: CAS-533
title: Share ref-log reads between GC and the orphan sweep
status: To Do
assignee: []
created_date: '2026-11-24 08:43'
labels:
  - 'user-impact:high'
dependencies: []
ordinal: 638000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection and the orphan sweep repeatedly read the same reference logs. This adds object-store requests and slows cleanup.

**Example.** PR 2542 measured about 956k successful reads per day on a pool with 800 tables. The sweep re-reads logs already read by the fold on every page.

**Goal.** Share one ordered reader and pass the live manifest set from the fold to the sweep.

**Details.**
- Three implementations read ref logs in order. `Gc/CasGc.cpp` uses `planRefStops` and the fold walk: exact `GET`s find the stop, and read-ahead reaches the last record planning found present.
- `Pool/CasRefProtocol.cpp` uses `recoverRefTableDetailedFromAuthority(Bounded)` for the orphan manifest sweep, `cas-fsck`, rebuild and mount recovery. It reads until a key is absent, with read-ahead to an old frontier or else 4 keys.
- The same file resolves cold cursors with point reads and no read-ahead. Two read-ahead mechanisms exist: `GcReadAhead` and a wrapper over `KeyReader`.
- The decode-error rule needed changes at four sites on 2026-11-23. Arithmetic read-ahead on 2026-11-24 fixed only the first reader. The sweep does not know the fold's planned stops.
- Step 1: build the fold and recovery walks on one ordered reader, with one stop plan, read-ahead and chain validation.
- Step 2: pass the live manifest set from the fold to the orphan sweep. The owner required this on 2026-11-23 so both phases share the log end without repeated requests.
- Write and review a short spec first. Related: CAS-29.1 (one exact probe per live life), CAS-358 (sweep replay cadence and snapshot owner view), CAS-532 (parallel planning in the common reader), CAS-501 (manifest read-ahead).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
