---
id: CAS-656
title: Stop a failed INSERT from losing rows through a covering merge
status: To Do
assignee: []
created_date: '2026-12-22 14:45'
updated_date: '2026-12-22 15:45'
labels:
  - 'area:write-path'
  - 'type:bug'
  - 'source:external-report-20261222'
dependencies: []
priority: high
ordinal: 759000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
An `INSERT` into a plain `MergeTree` table on a CAS disk that failed with code 210 "outcome is unknown" can lose its rows for good after a merge and a table reload. With `non_replicated_deduplication_window` the loss is silent: the client's retry with the same token is acknowledged and writes nothing.

Mechanism (read at `6467b3f2f251`; steps 1 to 5 reproduced by an external tester on `v26.8.39.20001.altinityantalya`):
1. The final rename of the part is a `Move` append to the ref log. Its outcome is unknown; `MergeTree` rolls the part back in memory.
2. Nothing settles the unknown append in the background. The next ref-log write of the same table (an insert, a merge, a part cleanup) sends the kept bytes again, so the part becomes durable under its final name while `MergeTree` does not know it (`CasRefLedger.cpp:3676-3681`, `:2844`).
3. A merge of the visible parts covers the block number of the hidden part: the merge predicate allows a merge across the gap.
4. At the next table load the hidden part is covered by the merged part, is loaded as outdated and is removed.
5. With deduplication: `MergeTreeSink::commitPart` records the block in the deduplication log before the rename (`MergeTreeSink.cpp:426`, rename at `:449`) and nothing removes the record on failure. Every retry with that token returns success.

The loss in steps 3 and 4 needs no deduplication. Not confirmed by a run: steps 3 and 4 without deduplication, and the case where the first append never landed and the table gets no later write before a restart.

Scope: plain `MergeTree` on CAS. `ReplicatedMergeTree` is not exposed: the block id reaches Keeper only after the rename, and the durable part is detached as `ignored_` at restart.

The user docs state the opposite and must change with this task: `troubleshooting.md` ("CAS commit errors") and `architecture/part-lifecycle.md` say that `MergeTree` loads such a part as active and its rows appear.

Options:
- CAS, medium, first: an unknown part publication converges to "not applied". Keep `{destination, expected manifest}`; when the kept append resolves as adopted, append `dropRefIfMatches(destination, expected)` in the same flush, before any other caller's append. This is option (a) of CAS-417. Residual: a restart between the adoption and the undo brings the part back (a duplicate, not a loss).
- Shared code, small, together with the first: `MergeTreeSink::commitPart` drops the deduplication record when `renameTempPartAndAdd` throws. Alone it turns the loss into a duplicate.
- CAS-393 (durable block id in the ref log), large, as planned.

Smallest experiment: plain `MergeTree` on CAS; lose the reply of the `Move` of the second insert; insert two more parts; `OPTIMIZE TABLE ... FINAL`; restart; `count()` must show four blocks, the claim is three.

Workaround today: after a 210 with "outcome is unknown" on a plain `MergeTree` table, `SYSTEM STOP MERGES` on the table, reload it, compare, then retry. Do not use `non_replicated_deduplication_window` on CAS tables whose clients retry with tokens.

Related: CAS-393 (deduplication half), CAS-417, CAS-395, CAS-545. Source: external fault-injection report of 2026-12-22, finding 10; analysis in `tmp/vz-feedback/REPORT-A.md` (master worktree, not committed).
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

2026-12-22: the docs statement quoted in the description is the text of antalya-26.8. The docs rework branch (docs/antalya-26.8/cas-docs-rework, cb4a2e605a14) already describes the merge case and the deduplicated retry in operations/health.md#failed-insert-mergetree; only architecture/part-lifecycle.md still needs the correction. See docs/superpowers/specs/2026-12-22-cas-docs-fixes-design.md.
<!-- SECTION:NOTES:END -->
