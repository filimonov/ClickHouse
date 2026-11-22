---
id: CAS-522
title: >-
  cas-fsck skips a committed manifest whose GET is absent while its HEAD
  succeeds, so a missing child blob goes unreported
status: To Do
assignee: []
created_date: '2026-11-22 11:47'
updated_date: '2026-11-22 12:23'
labels:
  - bug
  - fsck
  - 'impact:data-safety'
  - 'ga-20261122:major'
dependencies: []
priority: low
ordinal: 627000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
In the ref walk of `cas-fsck` (and of `SYSTEM CAS FSCK`, which runs the same code) a committed manifest whose body `GET` returns absent while its `HEAD` succeeds takes a branch that only continues (`Tools/CasFsck.cpp:1254-1257` at `a5dd1ab98da`): the manifest is recorded neither as `dangling` nor as `unchecked`, and its blobs never reach the set that is head-checked (`:1280`). A blob that this manifest names and that is missing from the pool is therefore not reported, and the scan can end clean.

Found while reviewing the spec for the partial-scan fix (CAS-9); the branch was confirmed by reading the code, not by a run. Not established: which real store conditions produce GET-absent with HEAD-present for a committed manifest (a store answering a body read with a restore-required error, an eventually consistent read, a body deleted between the two requests by a concurrent GC round: the last is benign and must stay quiet).

To do: decide what the branch must record (a hard finding when the state is stable; the existing inconclusive outcome when a concurrent GC round explains it), make the manifest's blobs either checked or counted as not checked, and add a test with a present-HEAD, absent-GET manifest that names a missing blob: the scan is not clean.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: stabilization-20261122
created: 2026-11-22 12:23
---
Reachability established 2026-11-22 (spec in tmp/intents/stab/c522-fsck-manifest-get-absent/SPEC.md, citations at 07c9aa85ee4). The branch exists: the walk reads the manifest with GET (Tools/CasFsck.cpp:1230), sends a HEAD only when the GET misses (:1241), and '!head && manifestStillReferenced' skips a GET-absent / HEAD-present manifest with nothing recorded (:1254-1257). But NO protocol schedule reaches that state on a store that meets the bucket contract: a manifest is written once, before any ref names it, and is only ever deleted; a concurrent GC delete between the two requests leaves the GET present, and a delete before the GET makes the HEAD miss too. Only a store that breaks read-after-write, or a proxy answering 404 without a parsable body, produces it. So this is not a release blocker: it is an inconsistency (the server's manifest reader and GC treat a GET miss alone as missing, while fsck would call that pool clean). Proposed fix, about 10 lines, not implemented: send a GET miss through the existing ref re-resolve whatever HEAD answers and record 'dangling' if the ref still names the manifest. Priority lowered; blocker label replaced by major. Not observed anywhere.
---
<!-- COMMENTS:END -->
