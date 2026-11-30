---
id: CAS-67
title: Warn when a removed CAS disk still holds its lease
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-30 22:53'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskSelector.cpp
priority: low
type: enhancement
ordinal: 81000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Removing a CAS disk from configuration does not release its mount lease on reload.

**Example.** The server logs only that the change applies after restart.

**Goal.** Tell operators about the retained lease and the available cleanup.

**Details.**
- Removing a CAS disk from `storage_configuration` and reloading produces only the generic "disappeared from configuration, this change will be applied after restart" warning (`src/Disks/DiskSelector.cpp:217`); the disk is not shut down. For a CAS disk the mount lease keeps being heartbeaten, so its `server_root_id` slot cannot be taken over by another server before a restart.
- Same disk-registry-caches-forever class as `mounts-and-lifecycle.md#disk-lifecycle-rev8-closure`, bounded by the restart.
- Short-term fix: a CAS-specific line naming the retained lease and the `SYSTEM CAS FORGET` verb.
- Provenance: BACKLOG/operability-and-introspection.md#cas-settings-not-reloadable-silently, removed-disk half; verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6). Superseded if the disk-lifecycle redesign (UNMOUNT ejects) lands first.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Removing a CAS disk from config and reloading logs a line naming the disk, the retained lease and `SYSTEM CAS FORGET`
- [ ] #2 `docs/en/antalya/cas/configuration.md` states that removing a CAS disk from config takes effect only after restart or `SYSTEM CAS FORGET`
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

2031-triage CAS-107: the removed-disk half (mount lease renewed until restart); reload half is CAS-66. Audit ranks CAS-107 #5 in 'Where to start'.

Identifier trace: the earliest docs mention of `server_root_id` is 2026-06-28 (2243419abe5); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01, stabilization batch 3: not taken as a small fix. Touches the upstream DiskSelector.cpp, has no unit seam and only a slow integration test (60 to 120 s). Evidence: tmp/stab/batch-03/SPEC.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Disks/DiskSelector.cpp:225 still logs only the generic 'disappeared from configuration' line; no CAS/lease mention in lines 215-232; docs configuration.md:388 lists SYSTEM CAS FORGET but no removed-disk statement found. Changes: none. Links: Superseded if the disk-lifecycle redesign (CAS-149) lands first. Pointers stale: DiskSelector.cpp:217 is now :225.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 4–6 h.
Assessment: size XS -> S, estimate 4–6 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add the reload warning and document the difference between stopping the local mount and removing the disk from the registry.
Finding: Reload retains the disk and renewer. FORGET stops the local mount, keeps the registry entry and may leave lease observation.
Remaining work: Add a CAS message beside the existing missing-config warning. Use `ContentAddressedMetadataStorage::tryFromDisk` and the I/O-free snapshot (:350–365,445–478) if quoting the root or checking lifecycle. For the live writable case, name the disk, the retained mount and `SYSTEM CAS FORGET '<disk>'`. Phrase lease ownership conditionally for transient or terminal states, with no writable-lease claim for read-only disks.
Links: CAS-66 covers settings edits to disks still in config. CAS-149 and CAS-296.1 own disk stop/ejection semantics and supersede the warning only if they change config removal too. CAS-296.2 can reuse the `FORGET` wording.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-67
---
<!-- COMMENTS:END -->
