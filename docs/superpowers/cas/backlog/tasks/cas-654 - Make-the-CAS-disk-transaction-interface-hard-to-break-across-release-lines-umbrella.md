---
id: CAS-654
title: >-
  Make the CAS disk transaction interface hard to break across release lines
  (umbrella)
status: To Do
assignee: []
created_date: '2026-12-22 12:13'
labels:
  - 'area:write-path'
  - 'complexity:epic'
  - 'theme:upstream-coupling'
dependencies:
  - CAS-198
  - CAS-177
  - CAS-529
  - CAS-112
  - CAS-111
  - CAS-508
  - CAS-652
  - CAS-539
  - CAS-113
  - CAS-259
  - CAS-15
  - CAS-26
  - CAS-417
  - CAS-347
  - CAS-83
  - CAS-321.6
  - CAS-318
  - CAS-80
  - CAS-370
  - CAS-565
  - CAS-566
  - CAS-567
  - CAS-569
  - CAS-232
priority: medium
ordinal: 757000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The CAS disk transaction (`ContentAddressedTransaction` behind `DiskObjectStorageTransaction`) is easy to break when CAS moves between release lines. CAS rebuilds the intent of the shared `MergeTree` code from the order of calls and from the shape of paths (`tmp_`, `delete_tmp_`, `.tmp_proj`, `detached`, `moving`), and the invariants it relies on are written nowhere the compiler or a test can check. A change in the shared code that keeps every signature can still leave a staged entry unpublished, publish a file under the wrong part, or end the server in a `noexcept` callback.

Goal: an interface where a broken invariant fails a test or a build at the place of the change, not a soak run weeks later.

Evidence that it breaks:
- Temporary projection parts left files in the parent part's manifest (https://github.com/Altinity/ClickHouse/pull/3142).
- The port of the series from 26.6 to 26.8 (https://github.com/Altinity/ClickHouse/pull/2647, https://github.com/Altinity/ClickHouse/pull/2704) dropped whole behaviours; record in `docs/superpowers/specs/2026-10-07-cas-antalya-26.8-port-regressions-design.md`.
- CAS-414 (done): plain merge and mutation committed first and renamed after; the replicated path did it in the other order.

Constraint: no CAS fields in shared structures and the smallest possible diff in shared code; a change to a shared interface must be acceptable upstream.

Linked tasks, by kind (all are dependencies of this task):

Contract with the shared code
- CAS-198 tests for the provider contract and the CAS dispatch through `DiskObjectStorageTransaction` (suggested first step: without contract tests every later change stays fragile)
- CAS-177 a CAS write failure inside `noexcept` `MergeTree` transaction callbacks
- CAS-529 writes through a projection's shared transaction after the parent committed
- CAS-112 encrypted disk over a CAS disk
- CAS-111 `always_use_copy_instead_of_hardlinks` on a CAS table

State of staged entries inside a transaction
- CAS-508 staged entries carry their provenance
- CAS-652 free staged entries after commit
- CAS-539 a failed staging finalize leaves a pending record
- CAS-113 record a durable publish before post-commit work that can throw
- CAS-259 `createHardLink` or `moveFile` of a staged inline entry
- CAS-15 one manifest for a single-file write on a committed part
- CAS-26 index `PartStaging::entries` by path

Rename, removal and temporary names
- CAS-417 a `Move` whose acknowledgement and verifying read were both lost
- CAS-347 precommit stays open for temporary part names
- CAS-83 the `delete_tmp_` repoint before a removal
- CAS-321.6 remove the parts of a dropped table in one namespace transaction

Meaning guessed from a file name or a path
- CAS-318 `Join` and `Set` tables: `tmp/n.bin` parsed as a part file
- CAS-80 `partFileMustStayBlob` and default file names
- CAS-370 late writes to namespace `_files/`

For upstream
- CAS-565, CAS-566, CAS-567, CAS-569, CAS-232
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The invariants CAS relies on in the shared transaction calls are listed in one place and each has a test that fails when it is broken
- [ ] #2 No CAS decision depends on parsing a file name or a path where the caller can state the intent
- [ ] #3 Every linked task is done or closed with a reason
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
