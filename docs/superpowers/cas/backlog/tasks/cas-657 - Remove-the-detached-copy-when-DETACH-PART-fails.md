---
id: CAS-657
title: Remove the detached copy when DETACH PART fails
status: To Do
assignee: []
created_date: '2026-12-22 14:45'
updated_date: '2026-12-22 14:45'
labels:
  - 'area:write-path'
  - 'type:bug'
  - 'source:external-report-20261222'
dependencies: []
priority: medium
ordinal: 760000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`ALTER TABLE ... DETACH PART` (and `DETACH PARTITION`) that fails after its first step leaves the part active and present in `detached/` at once. A later `ALTER TABLE ... ATTACH PARTITION` then adds the rows a second time, with no error.

Mechanism (read at `6467b3f2f251`): `StorageMergeTree::dropPart` calls `makeCloneInDetached` (`StorageMergeTree.cpp:2990`), then `createEmptyDataParts` and `renameAndCommitEmptyParts` (`:3000-3001`). When the second step throws, nothing removes the clone. `dropPartition` has the same order (`:3108`).

Scope: mostly shared code. A plain S3 disk reaches the same state on a network error while the empty part is written; a local disk on `ENOSPC` or `EIO`. On CAS the second step is a ref-log append, so the window is wider: any unknown or failed append triggers it. Plain `MergeTree` mainly.

Options:
- Shared code, small, recommended: on an exception after `makeCloneInDetached`, remove the clone, best effort. Upstream PR https://github.com/ClickHouse/ClickHouse/pull/123196 reorders `DETACH`; its description does not say it removes the clone on a failed commit. Propose the removal there or on top of it.
- CAS, large: the clone and the empty covering part as one ref-log transaction. Needs part-level intent in the shared interface (CAS-654).
- Docs: one line on `ATTACH PARTITION` after a failed `DETACH`.

Test: a failpoint after the clone (the existing `mt_throw_after_renaming_empty_parts` is close); assert that `system.detached_parts` is empty after the failed statement.

Workaround today: after a failed `DETACH`, compare `system.parts` with `system.detached_parts` and drop the detached copy before any `ATTACH PARTITION`.

Source: external fault-injection report of 2026-12-22, finding 12; analysis in `tmp/vz-feedback/REPORT-A.md` (master worktree, not committed).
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
2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->
