---
id: CAS-420
title: "Detect packed projection writes that were never finalized"
status: To Do
assignee: []
created_date: '2026-10-23 01:50'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - cas
  - 'area:write-path'
  - 'confidence:plausible'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: low
type: enhancement
ordinal: 523000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An unfinalized borrowed packed writer could leave projection data missing or stale. No current caller is known to skip finalization.

**Example.** A caller writes a projection and drops its writer before finalizing it.

**Goal.** Detect this mistake and test transaction boundary behavior.

**Details.**
- Packed-parts review: `tmp/review3/REPORT.md` item 7; deep #1, quality #2/#3, arch #5.
- Since `d8f44574b18`, borrowed `DataPartStorageOnDiskPacked` transaction methods share the parent's transaction. `beginTransaction` and `undoTransaction` return without acting on it. `commitTransaction` first finalizes the writer, then returns without committing the shared transaction.
- Earlier text incorrectly called all three methods no-ops. Before the change, the error was `Cannot commit shared transaction`.
- A caller that writes a sub-part and skips precommit or commit may publish the parent with missing or stale projection `data.packed`. No exception signals this. Every present caller finalizes.
- `is_precommitted` is never reset on the shared path. A write after commit throws `NOT_INITIALIZED`. The committed transaction's overlay stays referenced for the part's lifetime.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A modified, unfinalized borrowed packed writer is detected (chassert in the destructor path when no exception is in flight, or an unfinalized counter checked by the parent's precommit)
- [ ] #2 gtest: borrowed storage written and dropped without finalize fails; double commit and write-after-commit have pinned behavior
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
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Storages/MergeTree/DataPartStorageOnDiskPacked.cpp: beginTransaction (528) and the commit/undo paths (561, 596, 618) return early on has_shared_transaction; no destructor or unfinalized check in the file. Changes: area set to write-path; size unset -> small (S): one assertion or counter plus a gtest; risk set to low; confidence set to plausible; impact:data-loss; type unset -> enhancement: fail loudly on misuse of an existing storage; priority unset -> low: no priority set; every present caller finalizes. Size: S.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–3 d + CI.
Assessment: size S -> M, estimate 1.5–3 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Refuse the owner's commit while a modified borrowed archive remains unfinalized, including when the borrower has already been dropped.
Finding: Borrowed commit already finalizes. Skipping it and precommit can still hide a dirty child from the owner.
Remaining work: Track modified borrowed archives within the owner's transaction lifetime and retain an unresolved record if a dirty borrower disappears. Resolve it only after successful archive staging or explicit, verified discard of that projection's contribution. Check at the actual owner commit before storage side effects, including the cloud try-commit route if enabled.
Links: CAS-419 and CAS-421 cover related Packed paths and regression fixtures. There is no hard dependency. A standalone assertion is smaller, but a publication guard merits dedicated coverage.
Owner questions: 1. Should the first patch guard the MergeTree-owned Packed transaction only, or include externally owned Packed freeze transactions in the same acceptance scope?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-420
---
<!-- COMMENTS:END -->
