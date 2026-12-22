---
id: CAS-113
title: Record a committed part before cache cleanup can fail
status: To Do
assignee: []
created_date: '2026-07-26'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
priority: low
type: bug
ordinal: 151000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A part may be committed even though its insert reports failure.

**Example.** A `MEMORY_LIMIT_EXCEEDED` during cache invalidation can leave rollback unaware of a committed part.

**Goal.** Record the exact committed outcome before any later operation can throw.

**Details.**
- `promoteBuild` sets an optional flag before `eraseView` (`Parts/PartFolderAccess.cpp:352-383`), but `publishStaging` supplies no flag and stores the outcome only on return (`ContentAddressedTransaction.cpp:650-651`). A boolean alone does not preserve `created`. Prepare the exact outcome before append and publish it without allocation. Strict drop and effective repoint also need safe post-commit invalidation or replay evidence.
- Historical record, as originally reported; current corrections are above:

`CachedPartFolderAccess::promoteBuild` records the commit in an allocation-free region and exposes `commit_recorded`
(`CA/Parts/PartFolderAccess.cpp:297-330`, from `8e6fe6ef0af`), but then runs `eraseView`, which can allocate
(`:277-284`, `recordDecision` `:692`). `ContentAddressedTransaction::publishStaging` calls `promoteBuild` without
`commit_recorded` and assigns `out_slot` only on return (`CA/ContentAddressedTransaction.cpp:473-474`). A
`MEMORY_LIMIT_EXCEEDED` in `eraseView` therefore reports a committed publish as failed. Only allocation failure reaches it.
Fix: extend the no-throw-after-commit rule one frame outward (pass `commit_recorded`, or make `eraseView` non-throwing).

Provenance: BACKLOG/operability-and-introspection.md#partb-review-findings (2026-07-25 publish-confirm review residual); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Inject a post-commit allocation failure with `setPostCommitProbeForTest`. Verify `publishStaging` records the exact outcome.
- [ ] #2 Show that post-commit `eraseView` in `dropRef` and `repointRef` cannot throw, or prove replay is safe.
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
First recorded: 2026-07-26 (ba45217f307, by 'partb-review-findings')

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Parts/PartFolderAccess.cpp:318-333 eraseView still runs after the no-alloc region and can throw; ContentAddressedTransaction.cpp:627 calls promoteBuild without a commit_recorded argument. Changes: none. Pointers stale: PartFolderAccess.cpp:297-330 now ~:303-333; ContentAddressedTransaction.cpp:473-474 now ~:627.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 7–12 h.
Assessment: size S -> M, estimate 7–12 h (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: schedule: Carry the exact promotion outcome across the throwable cache epilogue so a failed disk transaction can compensate its own new ref.
Finding: Promotion can land before the rollback slot is filled. Repoint and strict drop also have throwable epilogues.
Remaining work: Give `promoteBuild` a caller-owned outcome destination for `publishStaging`. Prepare all owned fields before append and install the exact outcome by a statically checked no-throw move when setting the handle's terminal bit. Preserve the original exception and exact-match rollback, including unknown append outcomes and concurrent repoints. A boolean alone loses `created`, and a readback can see another writer's binding.
Links: Overlaps CAS-180 at cache invalidation and memory-safe rollback. Record the outcome before CAS-176.4 adds view seeding. Coordinate terminal-state semantics with CAS-186. No blocking dependency.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-113
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н7, gate G1: no silent wrong result or data loss).
What a user meets: An operation reported an error but its reference is durable: a part comes back after a restart (a duplicate on MergeTree, a detached part on Replicated).
Trigger and evidence: Mechanism found by reading the code; data loss or duplication was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Records a durable publish in `publishStaging` before any post-commit work that can throw. Other tasks of the item: CAS-417, CAS-395, CAS-411.
Needs: An experiment: the failure matrix of CAS-395 on 26.8.
---
<!-- COMMENTS:END -->
