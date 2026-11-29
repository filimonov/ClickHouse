---
id: CAS-261
title: "Reject reserved database and table names on CAS disks"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartPathParser.cpp
priority: low
type: bug
ordinal: 326000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Some database or table names make CAS route parts to the wrong references.

**Example.** An `Ordinary` database or table named `detached` can cause part operations to fail.

**Goal.** Reject ambiguous names when a table binds to CAS.

**Details.**
- `findPartDirComponent` scans for a `detached`/`moving` component before the part-dir grammar (`CA/Parts/PartPathParser.cpp:205-221`); the order is load-bearing and the ambiguity is pinned by `CASPartPathParser.DetachedNamedTableIsKnownAmbiguityFoldedAsReservedDir` (`src/Disks/tests/gtest_ca_wiring.cpp:247`).
- Under a deprecated `Ordinary` database, a table named `detached` gets its parts folded, and a database named `detached` collapses all its tables onto shared refs.
- Failures are loud, but the config is accepted.
- Same class as the encrypted-over-CA refusal (CAS-112).
- Provenance: BACKLOG/formats-and-storage.md#nonatomic-reserved-name-fold-no-refusal (2031-triage CAS-087); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Attaching such a table on a CAS disk fails with a message naming the reserved component
- [ ] #2 A test covers both the table-name and the database-name case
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
First recorded: 2026-08-21 (c459c34d897, by 'nonatomic-reserved-name-fold-no-refusal')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: known-ambiguity test still pinned (src/Disks/tests/gtest_ca_wiring.cpp:253) and findPartDirComponent still scans for the reserved component (Parts/PartPathParser.cpp:186); no refusal of a detached/moving-named table found in ContentAddressed/. Changes: none. Pointers stale: PartPathParser.cpp:205-221 now ~:186+; gtest_ca_wiring.cpp:247 now :253.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2 days + gates.
Assessment: size S -> M, estimate 1.5–2 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Reject the ambiguous path when MergeTree binds the table to CAS and cover explicit DDL that can create the same combination.
Finding: Reserved Ordinary names misroute refs. One admission helper should cover attach, rename and explicit policy changes.
Remaining work: Add a small MergeTree admission helper using the actual name-based table path and resolved disks. Compare the database and table components exactly with the reserved names and throw `BAD_ARGUMENTS` identifying the offending component, table and CAS disk.
Links: CAS-242 overlaps the reserved constants but can land independently. CAS-112 shares the early-refusal principle and needs a different admission point. No strict dependency or unblocker.
Owner questions: 1. Should this ticket also prevent a live config reload from adding CAS to an existing ambiguous table's policy, or should that receive separate work at policy installation? Recommend a separate ticket. 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-261
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М6, gate G7: documented limits and refused unsupported setups).
What a user meets: Unsupported combinations are accepted and fail later: `encrypted` over CAS (issue #2213), `always_use_copy_instead_of_hardlinks` (the mutation repeats forever), persistent `Join`/`Set` tables (insert fails, rows vanish after restart), and the names `detached`/`moving`.
Trigger and evidence: Issue #2213 for the `encrypted` case; the others come from the task study.
Workaround today: None recorded.
This task's part: Refuses a non-Atomic database or table named `detached` or `moving` on a CAS disk. Other tasks of the item: CAS-112, CAS-111, CAS-318, CAS-194.
Needs: Just the work.
---
<!-- COMMENTS:END -->
