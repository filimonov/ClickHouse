---
id: CAS-522
title: >-
  cas-fsck skips a committed manifest whose GET is absent while its HEAD
  succeeds, so a missing child blob goes unreported
status: To Do
assignee: []
created_date: '2026-11-22 11:47'
labels:
  - bug
  - fsck
  - 'impact:data-safety'
  - 'ga-20261122:blocker'
  - 'ga-gate:G4'
dependencies: []
priority: high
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
