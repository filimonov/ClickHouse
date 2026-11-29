---
id: CAS-415
title: Check whether stale precommits block part moves
status: To Do
assignee: []
created_date: '2026-10-22 20:18'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'area:write-path'
  - 'risk:medium'
  - 'confidence:probable'
  - 'origin:review'
  - 'complexity:small'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
milestone: m-8
dependencies:
  - CAS-346
priority: medium
type: task
ordinal: 518000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A leaked precommit may block a part move to the same name. The current `moveRefExact` builder rejects a destination precommit.

**Example.** An interrupted publish leaves a precommit under the final name. A replication rename may then retry until a sweep removes it.

**Goal.** Establish whether this happens in practice and how long cleanup takes. Decide how moves should treat dead writer epochs.

**Details.**
- The 2026-10-22 review named `moveRefIfMatches` and the message `destination has a live precommit`. The current builder is `moveRefExact`. The refusal and stale-epoch sweep have separate tests; a combined retry test remains.
- A successor sweep removes older-epoch bindings on namespace touch. Same-mount cleanup can drain an exact queued duty. Time and GC rounds do not make a current-epoch binding eligible.
- Historically, `moveRefIfMatches` (`Parts/PartFolderAccess.cpp`) refused a destination that has a live precommit (`CAS_OWNERSHIP_CONFLICT`, "destination has a live precommit"); `republishRef` tolerated it at that review. A precommit can leak under a final name when a publish is interrupted in the same epoch before the catch/abandon path runs. Until the stale-precommit sweep reclaims it, a rename onto that name can conflict and the replication queue can retry.
- Pin the facts: what the sweep horizon is (epoch change? time? GC round?), whether a rename re-drive can meet a leaked precommit in practice, and whether `moveRefIfMatches` should distinguish a precommit from a dead epoch from a live one. Source: second umbrella review of `feature/cas-disk-transactions`, 2026-10-22 (Needs verification #1, minor 7).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The sweep horizon for a leaked precommit is stated in `Parts/PartFolderAccess.h` next to `moveRefExact` (formerly `moveRefIfMatches`)
- [ ] #2 gtest: a Move onto a name with a leaked precommit conflicts, and succeeds after the sweep
- [ ] #3 Decision: whether a precommit from a dead writer epoch is treated as absent by the `Move` builder; replay must remain valid
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-10-23 (third umbrella review, needs-verification): a committed stale `tmp_merge_<part>` / `tmp_mut_<part>` ref left by a crash can become the `base_manifest_ref` of a new build of the same temporary name before the temp-dir cleaner runs (plain MergeTree clears at startup, `StorageMergeTree.cpp:312`; the replicated startup path is untraced). Same family as the leaked precommit: a stale durable binding under a name a new build reuses.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Parts/PartFolderAccess.cpp:667-670 still refuses a destination with a live precommit (CAS_OWNERSHIP_CONFLICT); no gtest for a Move onto a leaked precommit found. Changes: size medium -> small (S): state the horizon, one gtest, one decision; impact:availability. Size: S. Pointers stale: moveRefIfMatches no longer exists; the check is in moveRefExact (PartFolderAccess.cpp:667).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: destination refusal is covered, and same-epoch cleanup on intent HEAD has another path.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Document both cleanup paths and pin the exact durable binding through failed rename, successor cleanup and retry.
Finding: Active conflict is covered. Successor sweep removes older bindings; intent HEAD also drains exact same-mount cleanup duties.
Remaining work: AC1: state this horizon and same-mount duty path next to `moveRefExact` in `Parts/PartFolderAccess.h:339–346`. AC2: `MoveRefExactAbortsOnDestinationPrecommit` already pins refusal with a live handle and aborts it (`src/Disks/tests/gtest_cas_part_folder_access.cpp:2065–2077`). `SweepsOnlyStaleEpochPrecommitsKeepsCurrentEpoch` already pins older-epoch cleanup (`src/Disks/tests/gtest_cas_ref_writer.cpp:4021–4052`).
Links: CAS-346 delivered Move on 26.8. CAS-186 overlaps exact-release coverage. CAS-379 and CAS-391 cover build admission and epoch binding. The contract and regression fit a stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-415
---
<!-- COMMENTS:END -->
