---
id: CAS-655
title: Stop a failed ALTER mutation from running after a table reload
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
ordinal: 758000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`ALTER ... DELETE/UPDATE` on a plain `MergeTree` table on a CAS disk can return code 210 and still run after the next table load. Until then `system.mutations` does not show it, so the user cannot check before a retry. A retried non-idempotent `ALTER UPDATE` is applied twice.

Mechanism (read at `6467b3f2f251`, same at tag `v26.8.39.20001.altinityantalya`):
- `StorageMergeTree::prepareMutationEntry` writes `tmp_mutation_N.txt`, then `MergeTreeMutationEntry::commit` calls `disk->moveFile(tmp, mutation_N.txt)` (`MergeTreeMutationEntry.cpp:100-108`), and only then registers the entry.
- On CAS the move of a table-level file is get, `putNamespaceFile(dst)`, `removeNamespaceFile(src)` (`ContentAddressedTransaction.cpp`, the `move_table_verbatim` branch).
- When the put lands but its reply is lost for the whole request window, or the remove fails, `commit` throws. The destructor removes only `tmp_mutation_N.txt` (`MergeTreeMutationEntry.cpp:214-225`). `mutation_N.txt` stays and `loadMutations` runs it at the next start.

Scope: plain `MergeTree` on CAS only. `ReplicatedMergeTree` keeps mutations in Keeper. On a local disk and on a plain S3 disk the rename is atomic.

Options:
- CAS, small: in the verbatim move, settle a failed put by reading the destination back. Equal bytes: return success. Absent: throw "nothing is durable". Unreadable: throw an unknown outcome that names the file.
- Shared code, small: when `commit` throws, `MergeTreeMutationEntry` also removes the destination name, best effort. A no-op on a local disk.
- Docs: one line on `ALTER` and code 210 in `troubleshooting.md`.

Workaround today: after a 210 on `ALTER`, reload the table (`DETACH TABLE`, `ATTACH TABLE`, or a restart) and check `system.mutations` before a retry.

Source: external fault-injection report of 2026-12-22, finding 9; analysis in `tmp/vz-feedback/REPORT-A.md` (master worktree, not committed).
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
