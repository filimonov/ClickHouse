---
id: CAS-320
title: "Backport the partition move data-loss fix to 26.6"
status: To Do
assignee: []
created_date: '2026-09-28 15:50'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'touches:upstream-code'
  - 'risk:high'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:fixed-master'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:owner-call'
milestone: m-5
dependencies: []
references:
  - 'https://github.com/ClickHouse/ClickHouse/pull/108922'
priority: high
ordinal: 399000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A partition move can report success while the moved rows disappear.

**Example.** A destination merge can cover a part before the move commits.

**Goal.** Backport the upstream fix to `antalya-26.6` and prove it with a regression test.

**Details.**
- The current CAS fork has `dest_transaction.commit(dest_data_parts_lock)` at `src/Storages/StorageMergeTree.cpp:3588`.
  This task targets 26.6, whose current source was not provided for this review; its status there remains unverified.

- Historical report: On antalya-26.6 StorageMergeTree::movePartitionToTable inserts the moved parts into the destination as PreActive, releases the destination parts lock for the source-side work and commits later; a merge of two active destination neighbours selected in that window spans the moved part's block (getMaxLevelInBetween refuses only a strictly higher level), and dest_transaction.commit then marks the moved part Outdated ('Tried to commit obsolete part ... covered by'), while the source commits its empty covering parts: the rows are active in neither table, the client sees success.
  Upstream fixed it in PR https://github.com/ClickHouse/ClickHouse/pull/108922 (commit 5f4c7619667, 2026-06-30): dest_transaction.commit(dest_data_parts_lock) inside the same critical section. antalya-26.6 lacks the commit (verified 2026-09-28 by grep).
  Found while designing the pending-versions rule (docs/superpowers/specs/2026-09-28-mergetree-uncommitted-version-boundary-design.md rev.6-rev.9); draft with a deterministic test: tmp/cas252/issue_move_partition_to_table_covered_by_merge.md (not filed; it is a backport, not an upstream issue).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 PR #108922 cherry-picked onto antalya-26.6 with the deterministic regression test from the draft (pause after destination preactivation, insert above the moved block, OPTIMIZE, resume; moved rows stay active)
- [ ] #2 Test red before the cherry-pick on antalya-26.6, green after
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: upstream PR 108922 'Fix move partition intersecting parts' merged 2026-07-03 and is in this 26.8 branch (2135a0d7aa8); `git log --grep` on altinity/antalya-26.6 finds no cherry-pick. Changes: upstream reference added. Would settle it: whether antalya-26.6 carries the fix under a different commit message (check the destination commit in StorageMergeTree::movePartitionToTable on that branch). Upstream: fixed-master (https://github.com/ClickHouse/ClickHouse/pull/108922); already here for antalya-26.8; antalya-26.6 needs a backport.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: source confirms a 26.6-only backport.
Size: S -> M (label updated). Estimate: 10–15 h.
Assessment: size S -> M, estimate 10–15 h (bucket 2-3d), complexity medium, risk high, certainty high.
Recommendation: do now: Port the full merged change to 26.6 and qualify the deterministic row-loss test as a standalone bug fix.
Finding: 26.6 still unlocks before destination commit. Port the final PR diff and prove the acknowledged merge cut red and green.
Remaining work: Backport the net diff of #108922 to `StorageMergeTree::movePartitionToTable`, including the final destruction order. Keep the transactions outside the parts-lock scope so unwinding releases locks before destructor rollback (`MergeTreeData.cpp:10727–10743`). Keep source and destination operation locking, cleanup outside the parts locks, and failure propagation. Preserve the shared merge predicate and replication behavior.
Links: No hard dependency. Porting this removes the temporary 26.6-only `MovedPart` writer from the older CAS-252 pending-version design. CAS-504 shares the SQL entry point and concerns a separate GC cut.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-320
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: owner call (open: understood and safe fix).
Workaround: None in normal operation (stopping destination merges during every move is not a normal workaround).
Consequences: `MOVE PARTITION TO TABLE` reports success while the moved rows end up in neither table (silent data loss).
Exposure: Plain `MergeTree` on any disk, default configuration, when a destination merge covers the moved block before commit.
Fix: Upstream #108922 is merged upstream but not on 26.6; the port is 10-15 h with lock-order adaptation and a new regression, rated high risk (loss or deadlock in partition DDL).
Effect on this task: Owner decides whether the adapted port of #108922 is safe enough for 26.6; if not, the task has no remaining scope and is a candidate to close.
---
<!-- COMMENTS:END -->
