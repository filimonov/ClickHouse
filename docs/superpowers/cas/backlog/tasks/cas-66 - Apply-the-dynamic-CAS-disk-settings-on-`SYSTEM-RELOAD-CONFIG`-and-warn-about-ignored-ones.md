---
id: CAS-66
title: "Apply CAS settings when configuration is reloaded"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'area:observability'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:settings'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
  - 'ga-20261122:major'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedSettings.cpp
  - src/Disks/DiskObjectStorage/DiskObjectStorage.cpp
documentation:
  - docs/en/antalya/cas/configuration.md
priority: medium
type: enhancement
ordinal: 80000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A CAS disk silently keeps its old settings after a configuration reload. A typo can also go unreported until restart.

**Example.** An operator changes `gc_interval_sec` and runs `SYSTEM RELOAD CONFIG`; the old value remains active.

**Goal.** Apply supported settings at reload and report settings that require a restart.

**Details.**
- `ContentAddressedSettings::loadFromConfig` runs only when the disk is created (`MetadataStorageFactory.cpp:233`).
- On reload `DiskObjectStorage::applyNewSettings` forwards to `metadata_storage->applyNewSettings` (`src/Disks/DiskObjectStorage/DiskObjectStorage.cpp:984`), and `ContentAddressedMetadataStorage` does not override the empty base (`IMetadataStorage.h:365`).
- An operator who edits `gc_interval_sec`, cache budgets or `gc_round_*` budgets and reloads gets success, no log line and no change, while the S3 half of the same block does reload (`DiskObjectStorage.cpp:988`). A typo added by edit-and-reload is not diagnosed until restart either.
- Several `gc_round_*` budgets still exist. `gc_round_graduation_budget` is retired and can map to `gc_round_intent_create_budget`.
- Creation identities (`server_root_id`, `gc_shards`, `blob_hash`, `scratch_path`, `staging_backend`) must stay restart-only.
- Shape: override `applyNewSettings`, re-parse and validate the block, apply the dynamic subset (GC cadence and budgets, cache budgets, `gc_enabled`), and log a warning naming each changed creation-time key as ignored until restart.
- Matters for the pre-deployment defaults review (roadmap §7).
- Provenance: BACKLOG/operability-and-introspection.md#cas-settings-not-reloadable-silently, reload half (2031-triage CAS-107); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Changing `gc_interval_sec` and a cache budget, then `SYSTEM RELOAD CONFIG`, changes behaviour without a restart, proven by a test
- [ ] #2 Changing a creation-time key logs a warning naming the key as ignored until restart
- [ ] #3 An unknown or invalid CAS key introduced by a reload is reported at reload time and the previous settings stay in force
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
First recorded: 2026-08-21 (f4acc4f955d, by 'cas-settings-not-reloadable-silently')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep applyNewSettings under cas-pr1 ContentAddressed/ returns nothing: no override, base is still empty. Changes: impact:operability.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 4–5 working days.
Assessment: size M, estimate 4–5 working days (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: schedule: Implement per-disk CAS validation and live updates with explicit scheduler policy and a coherent snapshot of per-round limits.
Finding: CAS reload is still a no-op. Round caps already have a snapshot boundary; cadence, enablement and zero-cache transitions need wiring.
Remaining work: Add the CAS metadata override with the factory's parsing context, an explicit dynamic-key list, and warnings comparing each restart-only value with the effective mounted value. Validate the full candidate before publishing dynamic CAS state. Keep mount identity, transport/lease safety settings and stored bytes fixed. Publish the eight caps together to each new round using the existing initialization boundary.
Links: No formal dependency. Share the operator-intent state with CAS-1.2 and avoid overlapping lifecycle-lock changes with CAS-54. CAS-297 owns defaults, independently of their reloadability. Too broad for a stabilization commit.
Owner questions: 1. When config is disabled and re-enabled after an explicit STOP, should GC resume automatically or remain stopped until START? Keep explicit STOP across the reload unless the owner chooses otherwise.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-66
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М5, gate G4: pool is operable and verifiable).
What a user meets: `SYSTEM RELOAD CONFIG` does not apply CAS settings; any GC setting needs a restart.
Trigger and evidence: Reasoned from the code; no observation cited.
Workaround today: Restart the server.
This task's part: Applies the dynamic CAS disk settings on `SYSTEM RELOAD CONFIG` and warns about ignored ones; medium, 4-5 d. It also bounds credential rotation to a restart of every server.
Needs: Just the work: medium, 4-5 d.
---
<!-- COMMENTS:END -->
