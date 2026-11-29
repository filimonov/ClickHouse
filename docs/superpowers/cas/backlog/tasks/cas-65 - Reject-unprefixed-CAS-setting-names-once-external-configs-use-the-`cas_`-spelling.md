---
id: CAS-65
title: "Reject old CAS setting names after migration"
status: To Do
assignee: []
created_date: '2026-08-25'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'complexity:small'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:review'
  - 'impact:ux'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:1d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedSettings.cpp
  - src/Disks/tests/gtest_cas_settings.cpp
documentation:
  - docs/en/antalya/cas/configuration.md
  - docs/en/operations/storing-data.md
priority: low
type: chore
ordinal: 79000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Plan the removal of unprefixed CAS setting names.

**Why.** The loader still accepts those names with a warning during migration.

**Goal.** Reject old names only after external configurations have migrated.

**Details.**
- Scheduled removal, not a defect. `ContentAddressedSettings::loadFromConfig` (`CA/ContentAddressedSettings.cpp:115-222`) still accepts the unprefixed spelling, applies it and emits one aggregated `LOG_WARNING` (`:218-222`).
- While the window is open, a stale config runs with a warning nobody reads.
- Trigger: the CAS configurations in the `clickhouse-regression` suite are on the `cas_` spelling (external; not checkable from this repo).
- Work: replace the warning and apply loop with a throw listing every unprefixed name and its `cas_` spelling; rewrite `LegacySpellingStillLoadsDuringMigrationWindow` and `PartialMigrationLoadsAndReportsEveryLegacyKey` (`src/Disks/tests/gtest_cas_settings.cpp:248`, `:256`) into one test that pins the rejection; drop the deprecation text from `docs/en/antalya/cas/configuration.md` (section `#migration-from-unprefixed-keys`) and `docs/en/operations/storing-data.md`.
- Keep this separate from the spec C2 rule that removed `cas_gc_round_*` keys stay accepted as no-ops for one release.
- Provenance: BACKLOG/operability-and-introspection.md#cas-config-prefix-window (landed with 917600b122b); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
- Blocked on the external clickhouse-regression migration.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A config with an unprefixed CAS setting fails disk creation with an error naming the key and its `cas_` spelling
- [ ] #2 The migration tests are replaced by one test pinning the rejection, and the deprecation text is gone from both docs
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
First recorded: 2026-08-25 (c2fd57cb32a, by 'cas-config-prefix-window')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Disks/tests/gtest_cas_settings.cpp:387 and :427 still pin the legacy spelling loading; blocked on the external regression-suite migration (not checkable here). Changes: impact:ux. Pointers stale: gtest_cas_settings.cpp tests now at :387 and :427 (task says :248, :256).
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + external migration.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low -> medium, certainty high.
Recommendation: defer: Migrate and qualify the deployment and regression templates before making the spelling change a startup error.
Finding: Cached external release still mounts bare server_root_id. The CAS loader accepts it and warns, so the removal trigger is unmet there.
Remaining work: Once the external templates and upgrade instructions are ready, collect recognized bare keys by base name and throw one `BAD_ARGUMENTS` with each replacement before parsing or applying setting values. Deduplicate repeated bare names. Keep duplicate-prefixed and unknown-prefixed rejection, transactional validation, generic disk/backend keys and bare `skip_access_check`.
Links: Prerequisite is the external regression/template migration. Coordinate the upgrade note with CAS-241 if the cut coincides with that release. Keep out of stabilization until the external consumers have migrated and a removal release is agreed.
Owner questions: 1. After the external suite is migrated, should rejection start in the next feature release or remain a warning for one more supported release while deployed configs are converted?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-65
---
<!-- COMMENTS:END -->
