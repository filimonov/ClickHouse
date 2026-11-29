---
id: CAS-110
title: "Decide how operators opt in to experimental CAS disks"
status: To Do
assignee: []
created_date: '2026-08-22'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'touches:settings'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-0
dependencies:
  - CAS-109
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp
  - docs/en/antalya/cas/index.md
priority: medium
type: task
ordinal: 148000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The static CAS configuration has no explicit experimental gate.

**Example.** An operator can select `metadata_type=cas` without a separate warning.

**Goal.** Decide how opt-in works and document or implement that decision.

**Details.**
- CAS has no `allow_experimental_*` setting and the `"cas"` registration prints no warning (`src/Disks/DiskObjectStorage/MetadataStorages/MetadataStorageFactory.cpp:219-245`); the practical gate is one config line. `docs/en/antalya/cas/index.md:77` calls CAS experimental but does not say the config line is the opt-in. This is the difference between "a user opted in" and "a user typed a metadata_type".
- The dynamic SQL path has its own gate (`dynamic-cas-disk-gate`); this item is the static `storage_configuration` path. Opus review M11, P2.
- Provenance: BACKLOG/operability-and-introspection.md#no-experimental-gate (opus review M11); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An owner decision is recorded: a gate (setting or loud registration warning) or the docs stating the config line is the gate
- [ ] #2 The chosen option is implemented, and `index.md`'s Status section matches it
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
First recorded: 2026-08-22 (8b9cd77b94e, by 'no-experimental-gate')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no allow_experimental_cas / gate setting in src or docs/en (same grep as CAS-108); decision still owner's. Changes: none. Links: Related CAS-108 (dynamic SQL path gate). Would settle it: owner decision (gate vs docs only) and whether docs/en/antalya/cas/index.md Status now names the config line as the opt-in. Owner question: Is the static storage_configuration line the experimental opt-in (document it), or add a setting / loud warning?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: Status already calls it opt-in per disk, but the static policy choice has not been established.
Size: S (unchanged). Estimate: 0.5–5 h for docs/warning.
Assessment: size S, estimate 0.5–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: needs owner decision: Confirm the existing per-disk configuration as the static opt-in and document that in the same Status edit as CAS-109.
Finding: Status already says per-disk opt-in. The static policy decision is open and a new required flag would affect restart.
Remaining work: Record the owner's choice. Prefer editing Status and the configuration guide to state exactly what the static declaration opts into, while applying decision-4's format-freeze wording through CAS-109. For docs-only, verify links and both target branches' rendered wording. If a warning is chosen, emit it when constructing an actual static CAS disk and check it in a configured-disk startup test.
Links: CAS-109 is the declared dependency and shares the Status edit. CAS-108 overlaps in terminology and the creator only; its design explicitly leaves configured disks enabled regardless of the SQL opt-in, so coordinate wording. No downstream task named.
Owner questions: 1. For static CAS disks, is the per-disk declaration sufficient (document it), should construction log a warning, or should operators have to set an additional server flag?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-110
---
<!-- COMMENTS:END -->
