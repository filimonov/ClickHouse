---
id: CAS-274
title: "Avoid reading blob bytes for moves within one CAS pool"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'needs:measurement'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1d'
dependencies: []
references:
  - src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp
  - utils/ca-soak/scenarios/cards/s36_s37_disk_move.py
priority: low
type: enhancement
ordinal: 339000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A move between CAS disks in one pool reads every part file again.

**Example.** Moving a part reads its blobs even though the destination can already reach them.

**Goal.** Reuse the source references when a same-pool move can safely do so.

**Details.**
- For a CA destination, `DataPartStorageOnDiskBase::clonePart` (`src/Storages/MergeTree/DataPartStorageOnDiskBase.cpp:790-813`) runs `copyDirectoryContentIntoTransaction` (`:637-661`), a sequential `readFile`+`writeFile` per file, only to rediscover blob references the source manifest already names.
- The upload side is near-free (HEAD-before-PUT dedup), the read side is not.
- Unverified: whether the MOVE target ref collides with the source's existing ref when both disks share the table namespace; the S37 CA-to-CA leg on `ca_local3` decides it.
- Low value: two CA disks on one pool relocate nothing physically, and a move to another pool cannot relink anyway.
- Provenance: BACKLOG/replication.md#same-pool-move-reads-every-byte (2031-triage CAS-120); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The S37 CA-to-CA leg result is recorded, and it answers whether the target ref collides
- [ ] #2 If kept, a same-pool move adopts the source manifest's references and reads no blob bytes (checked by read counters)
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
First recorded: 2026-08-21 (b9a1774ba4e, by 'same-pool-move-reads-every-byte')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: DataPartStorageOnDiskBase.cpp:776-790 clonePart to a CA disk still runs copyDirectoryContentIntoTransaction (read+write per file); no same-pool reference carry exists. Changes: none. Pointers stale: DataPartStorageOnDiskBase.cpp:790-813,:637-661 now ~:770-800,~:725+. Would settle it: the S37 CA-to-CA leg result on ca_local3 (AC1: does the target ref collide with the source ref), not recorded in the task.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: streaming remains, but S37 exercises only one CAS disk and the collision depends on the two disks' namespace identities.
Size: M (unchanged). Estimate: 1 d baseline + 3–4 d if kept.
Assessment: size M, estimate 1 d (bucket 1d), complexity medium, risk low -> high, certainty high.
Recommendation: rewrite the task: Replace the S37 criterion with a dedicated distinct-root fixture and get an explicit decision on whether this placement is supported and worth optimizing.
Finding: S37 has one CAS disk. Staging is distinct. Final refs collide for shared-root aliases and differ across roots.
Remaining work: Qualify a dedicated explicit `MOVE PART` with two writable disks on the same object prefix and different server roots. Record the exact source, moving and final refs, destination placement and checksums. Add an alias case that refuses a same-route move before staging. If supported, add a scoped CAS whole-part clone at the mover's staging seam.
Links: CAS-273 covers peer relink into the same mover and can share staging coverage. CAS-116 can qualify local-to-CAS and back independently. No declared dependency. The optimization is larger than a stabilization commit.
Owner questions: 1. Is moving between distinct server roots in one physical pool a supported placement policy worth optimizing, or should this task stop at documenting or refusing same-pool moves?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-274
---
<!-- COMMENTS:END -->
