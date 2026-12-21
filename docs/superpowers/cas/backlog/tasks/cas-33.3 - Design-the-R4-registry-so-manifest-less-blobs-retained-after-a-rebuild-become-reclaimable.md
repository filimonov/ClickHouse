---
id: CAS-33.3
title: Design safe reclamation of blobs left after a rebuild
status: To Do
assignee: []
created_date: '2026-07-29'
updated_date: '2026-12-21 21:07'
labels:
  - 'user-impact:none'
  - 'area:gc'
  - 'complexity:large'
  - 'risk:high'
  - 'touches:on-s3-format'
  - 'confidence:solid'
  - 'needs:spec'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies: []
references:
  - CA/Gc/CasGc.cpp
  - docs/superpowers/cas/2031-triage.md
documentation:
  - docs/superpowers/cas/2026-09-03-test-vacuity-audit/AUDIT-B.md
parent_task_id: CAS-33
priority: medium
type: design
ordinal: 43000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A rebuild can leave blobs that no manifest names. They may remain in storage indefinitely.

**Why.** The `OrphanBlobIsRetainedNotCondemned` test protects this conservative behavior.

**Goal.** Design a point-readable ownership record that permits safe reclamation.

**Details.**
- Since Task 11 a rebuild condemns nothing, so a blob no manifest names is retained and shows as non-draining fsck `unaccounted`.
- By design and pinned by `OrphanBlobIsRetainedNotCondemned`.
- No substitute reclamation is allowed: guessing from a listing reopens the r5-finding-4 vector (LIST never authorizes destruction, decision-2).
- Closes when an R4 registry gives a positive, point-readable record of which bodies are owned.
- New object kind, so decision-4 applies.
- Provenance: BACKLOG/gc.md [REBUILD R4 residual — manifest-less blobs unreclaimable] (also CAS-025, CAS-075 in 2031-triage); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec describes the registry, its format version and compatibility path, and why it cannot delete a still-named blob
- [ ] #2 The spec is reviewed and accepted by the owner before any code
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
First recorded: 2026-07-29 (b8f5c9a8453, by 'REBUILD R4 residual — manifest-less blobs unreclaimable')

2026-12-21: related draft docs/superpowers/specs/2026-12-21-cas-rebuild-condemned-rows-design.md: a rebuild writes a fold seal with an empty condemned summary, so blobs condemned and not yet deleted at the time of a rebuild are never deleted (no GC code lists blobs/). The draft carries the condemned rows of the adopted seal into the rebuilt one. Review note: a rebuild can also resolve a hold that suppresses pool-wide deletion and restart rotating budgets, so the change needs its own adversarial review. Four open decisions are listed in the draft.

OWNER 2026-12-21: deferred. Full record in docs/superpowers/cas/reports/2026-12-21-review-followup/README.md, section A2: the defect (a candidate row without a confirmed intent is lost by a rebuild, a one-time bounded space leak, size not measured), why the change is not safe to implement yet (no own review; review-r2-codex.md finding 1: a rebuild resolves a pool-wide hold and restarts rotating budgets, so carried rows of other lives progress to deletion; open proof that the rebuilt seal with carried rows is a valid parent of a regular fold; new trust in rebuilt edges for a candidate whose manifest is deleted; four open decisions), the asymmetry (today a leak, a mistake deletes a live blob) and the cheapest next step (measure candidate rows without an intent at REBUILD FORCE on a loaded pool). Draft: docs/superpowers/specs/2026-12-21-cas-rebuild-condemned-rows-design.md; study: docs/superpowers/cas/reports/2026-12-21-review-followup/condemned-rows-study.md. Priority raised low -> medium: the leak reaches every pool that runs the documented REBUILD FORCE after an upgrade.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: gtest_cas_rebuild_condemn_nothing.cpp:254 OrphanBlobIsRetainedNotCondemned still pins the behaviour; no registry spec found in docs/superpowers/specs by name. Changes: none. Would settle it: whether the blob-intent records of this branch (branch name cas-blob-intents) already give the positive point-readable record this task asks for.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 5–7 days design.
Assessment: size L, estimate 5–7 days (bucket 2w), complexity high, risk high, certainty high.
Recommendation: schedule: Specify durable upload coverage and prove it can feed the existing intent pipeline before seeking approval to implement it.
Finding: Gen4 rebuild recovers matching intent-backed work. A bare body still needs durable upload evidence or fenced repair.
Remaining work: For criterion 1, write the versioned design around a durable nomination recorded before every physical publication, with point-readable admission, settlement and recoverable progress even when LIST omits a record.
Links: Child of CAS-33. CAS-33.2 should inform late-arrival coverage. CAS-33.1 is distinct stale-positive triage. Coordinate offline backfill with CAS-506 if selected, and preserve CAS-504's cut-skew invariant.
Owner questions: 1. Should R4 cover newly registered publications only, or also include a separately fenced legacy backfill with its own completeness proof? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-33.3
---
<!-- COMMENTS:END -->
