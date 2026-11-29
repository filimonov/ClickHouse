---
id: CAS-260
title: "Protect an existing named freeze on a CAS disk"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'confidence:plausible'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
milestone: m-3
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
priority: medium
type: bug
ordinal: 325000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A repeated named freeze can mix files from different parts in a snapshot.

**Example.** Freeze as `x`, replace a partition with the same part name, then freeze as `x` again.

**Goal.** Reject an occupied shadow ref and preserve the first snapshot.

**Details.**
- `ContentAddressedMetadataStorage::isDirectoryEmpty` answers `true` for every part-shaped directory, shadow parts included (`CA/ContentAddressedMetadataStorage.cpp:1928-1947`), so `DiskObjectStorage::removeDirectory` reaches the ref-unlink.
- The side effect: the `DIRECTORY_ALREADY_EXISTS` guard that makes a repeated `ALTER TABLE ... FREEZE WITH NAME 'x'` fail upstream never fires, the second freeze stages into the same shadow ref, and `publishStaging` merges old and new entries.
- Harmless for an unchanged part.
- After `REPLACE PARTITION` or `ATTACH PARTITION FROM` reuses a part name (e.g. `all_1_1_0`), the frozen ref silently mixes files from two parts.
- Cross-disk `ATTACH PARTITION FROM` into CAS works since `cfe9a6a3615`, which widens reachability.
- Fix options: keep the listing-based answer for shadow part dirs, or refuse an existing shadow ref on the FREEZE staging path.
- Provenance: BACKLOG/formats-and-storage.md#freeze-name-reuse-merges-shadow-ref (2031-triage CAS-086); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A stateless test freezing twice with the same name fails the second time, as on a local disk
- [ ] #2 A gtest next to the existing shadow-shape cases pins the chosen fix; part removal still reaches the ref-unlink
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
First recorded: 2026-08-21 (c459c34d897, by 'freeze-name-reuse-merges-shadow-ref')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: ContentAddressedMetadataStorage.cpp:2016-2027 isDirectoryEmpty still answers true for every part-shaped dir (part and projection dirs), the mechanism the task names; no FREEZE-twice test found. Changes: none. Pointers stale: CA/ContentAddressedMetadataStorage.cpp:1928-1947 now :2010-2029. Would settle it: a run of two FREEZE WITH NAME 'x' on a CAS disk showing the second one succeeds and merges entries (consequence not re-run).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 d.
Assessment: size S -> M, estimate 1.5–2.5 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: do now: Make each SQL freeze clone create-only at its destination ref, with a regression that checks the original shadow manifest after refusal.
Finding: Full freezes can repoint an occupied shadow ref. Packed bypasses the Backup guard and needs the same create-only rule.
Remaining work: Carry create-only intent for SQL `FREEZE` to the CAS destination staging for Full and Packed, including the Packed direct hardlink path and projection paths sharing the parent ref. Prefer a narrow opt-in for this clone, keeping legitimate standalone part edits on the existing repoint path.
Links: No hard prerequisite. CAS-251 shares the shadow ownership fixture and CAS-419 touches Packed clone paths. Land independently of the wider clone work. Full and Packed collision coverage make this larger than a small stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-260
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М7, gate G1: no silent wrong result or data loss).
What a user meets: A second `FREEZE WITH NAME` with the same name overwrites the first snapshot with a mix of files.
Trigger and evidence: Reasoned from the task study; no observation cited.
Workaround today: None recorded.
This task's part: Refuses a second `FREEZE WITH NAME` into an existing shadow ref on a CAS disk; medium, 1.5-2.5 d.
Needs: Just the work: medium, 1.5-2.5 d.
---
<!-- COMMENTS:END -->
