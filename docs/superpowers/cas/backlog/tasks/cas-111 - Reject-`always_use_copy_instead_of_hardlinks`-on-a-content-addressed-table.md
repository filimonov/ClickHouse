---
id: CAS-111
title: Reject or support copy mode on CAS tables
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'ga-20261122:major'
milestone: m-8
dependencies: []
references:
  - src/Storages/MergeTree/MergeTreeData.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
priority: medium
type: bug
ordinal: 149000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A CAS table accepts a copy setting that can make mutations fail repeatedly.

**Example.** With `always_use_copy_instead_of_hardlinks = 1`, an unchanged Wide part clone can raise `NOT_IMPLEMENTED`.

**Goal.** Reject the unsupported setting clearly, or make the copy path work.

**Details.**
- The original DDL case is `ALTER ... MODIFY SETTING always_use_copy_instead_of_hardlinks = 1`.
- Correction: direct Wide file copies now stream; plain `ATTACH` and `REPLACE` do not pass the setting. The unchanged Wide clone still reaches `generateObjectKeyForPath` (`ContentAddressedTransaction.cpp:761-763`). Keep stored tables loadable so operators can clear the setting. Check every disk in the effective policy.
- Historical record, as originally reported; current corrections are above:

Nothing rejects `always_use_copy_instead_of_hardlinks` (`src/Storages/MergeTree/MergeTreeSettings.cpp:1922`) on a CAS table
at `CREATE` or `ALTER ... MODIFY SETTING`. Once on, mutations (`MutateTask.cpp:2599`, `:2622`), the unchanged-part clone
(`:3418`) and same-disk `ATTACH/REPLACE/MOVE PARTITION` (`StorageMergeTree.cpp:3231`) take the copy branch, which reaches
`ContentAddressedTransaction::generateObjectKeyForPath`, a `notYet` throw (`CA/ContentAddressedTransaction.cpp:578-581`).
Fail-closed `NOT_IMPLEMENTED`, no corruption, but a mutation entry retries forever and the message blames a wrapping layer.
Not affected: `ALTER TABLE FREEZE`, BACKUP/RESTORE, zero-copy (dead on CAS). Fix: reject like the `SUPPORT_IS_DISABLED` gates
in `MergeTreeData::checkAlterIsPossible`, or serve `copyFile` as a manifest carry-forward like `createHardLink`.

Provenance: BACKLOG/operability-and-introspection.md#always-copy-instead-of-hardlinks-no-gate (2031-triage CAS-085); line numbers re-derived; verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Reject `always_use_copy_instead_of_hardlinks = 1` clearly at `CREATE` and `ALTER`, or support a successful mutation.
- [ ] #2 Cover the chosen behavior with a stateless test.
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
First recorded: 2026-08-21 (b03f1c765f8, by 'always-copy-instead-of-hardlinks-no-gate')

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep in cas-pr1/src: always_use_copy_instead_of_hardlinks is read only in StorageReplicatedMergeTree/MutateTask/StorageMergeTree paths, no CREATE/ALTER gate in MergeTreeData; generateObjectKeyForPath still notYet at ContentAddressedTransaction.cpp:732-735. Changes: none. Pointers stale: CA/ContentAddressedTransaction.cpp:578-581 is now :732-735.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Reject newly introduced CAS-plus-copy combinations during DDL and keep stored tables loadable so operators can clear the setting.
Finding: The unchanged Wide clone reaches NOT_IMPLEMENTED. Direct Wide file copies now stream, and plain ATTACH/REPLACE omit the setting.
Remaining work: Prefer a clear `SUPPORT_IS_DISABLED` DDL error naming the setting and CAS disk. Reuse a predicate over all disks in the resolved effective policy, using the `disk` versus `storage_policy` selection in `MergeTreeData.cpp:930–942`.
Links: No declared dependencies or downstream task. CAS-108 only affects the optional inline-disk test fixture. Small separate stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-111
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М6, gate G7: documented limits and refused unsupported setups).
What a user meets: Unsupported combinations are accepted and fail later: `encrypted` over CAS (issue #2213), `always_use_copy_instead_of_hardlinks` (the mutation repeats forever), persistent `Join`/`Set` tables (insert fails, rows vanish after restart), and the names `detached`/`moving`.
Trigger and evidence: Issue #2213 for the `encrypted` case; the others come from the task study.
Workaround today: None recorded.
This task's part: Rejects `always_use_copy_instead_of_hardlinks` on a CAS table; 1 d. Other tasks of the item: CAS-112, CAS-318, CAS-194, CAS-261.
Needs: Just the work.
---
<!-- COMMENTS:END -->
