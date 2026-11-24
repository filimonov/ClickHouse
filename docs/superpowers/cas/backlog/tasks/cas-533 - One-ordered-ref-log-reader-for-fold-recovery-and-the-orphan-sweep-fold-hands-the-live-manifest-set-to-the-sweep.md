---
id: CAS-533
title: >-
  One ordered ref-log reader for fold, recovery and the orphan sweep; fold hands
  the live manifest set to the sweep
status: To Do
assignee: []
created_date: '2026-11-24 08:43'
labels: []
dependencies: []
ordinal: 638000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The ref log is read in order by three separate implementations, each with its own rule for the end of the chain and for read-ahead:
1. Gc/CasGc.cpp: planRefStops plus the fold walk (stop found by exact GETs; read-ahead up to the last record planning read present).
2. Pool/CasRefProtocol.cpp: recoverRefTableDetailedFromAuthority(Bounded), used by the orphan manifest sweep, cas-fsck, rebuild and mount recovery (reads until a key is absent; read-ahead up to an old frontier, else 4 keys).
3. Pool/CasRefProtocol.cpp: cold cursor resolution (point reads, no read-ahead).
Two read-ahead mechanisms exist: GcReadAhead and KeyReader with a wrapper over it.

Cost seen: the decode-error rule had to be applied at four sites (2026-11-23); the arithmetic read-ahead of 2026-11-24 fixed only reader 1; the sweep re-reads on every page the same logs the fold read in the same round (PR 2542: about 956k successful reads per day on a pool with 800 tables) and knows nothing of the stops the fold planned.

Step 1: one ordered reader (one stop plan, one read-ahead, one chain validation); the fold walk and the recovery walk are built on it. Step 2: the fold, having read the logs, hands the set of live manifests to the orphan sweep, so the sweep does not rebuild it per page (owner's requirement of 2026-11-23: the knowledge of where a log ends serves both phases without repeated requests).

Needs a short spec and a review before code. Related: CAS-29.1 (drop the global listing; one exact probe per live life), CAS-358 (sweep replay cadence and the snapshot owner view), CAS-532 (parallel planning: do it inside the common reader, not as a fourth loop), CAS-501 (manifest read-ahead).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
