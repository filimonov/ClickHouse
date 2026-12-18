---
id: CAS-182
title: Keep each part-folder view matched to its manifest
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:low'
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:duplicate'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
references:
  - R/Parts/PartFolderAccess.cpp
  - R/Parts/PartFolderAccess.h
priority: medium
type: bug
ordinal: 239000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A reader could receive a view built for a different manifest.

**Example.** A ref repoint during a cold build could produce `FILE_DOESNT_EXIST`.

**Goal.** Keep concurrent builds for different manifest identities separate.

**Details.**
- The following describes the historical defect. Current builds key by both ref and manifest identity.

- The single-flight key is `ns + ref` (`PartRefKey::cacheKey`, `R/Parts/PartFolderAccess.h:34`); a follower returns `future.get()` (`PartFolderAccess.cpp:258`) without checking the view's manifest id against the one it resolved.
Only the stale-tolerant `CachedForLoad` mode uses single flight and each view is single-manifest, so no mixed-manifest view exists.
Real effect: a follower straddling a repoint gets the neighbouring manifest's view and can surface a spurious `FILE_DOESNT_EXIST`.
Preferred fix: compare `manifestId()` after the wait and re-resolve on mismatch; keying by `ns+ref+manifest_id` is the alternative and loses sharing.

- Provenance: BACKLOG/ref-protocol.md#part-folder-single-flight-manifest-keying (2031-triage CAS-019). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A follower receives its resolved manifest after a repoint during a build, verified by a gtest. Keying by manifest identity is an alternative to re-resolution.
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
2026-11-30 review: closed, `Parts/PartFolderAccess.cpp:264-278` keys builds by the resolved manifest identity; CAS-525 records the fix and reachability study.

First recorded: 2026-08-21 (d8c5e8de79a, by 'part-folder-single-flight-manifest-keying')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: duplicate (high). Evidence: Parts/PartFolderAccess.cpp:252-263 follower returns future.get() keyed by cacheKey only, no manifestId check: the same defect and the same fix as CAS-323, which also asks for the read-your-writes audit and the gtest. Changes: none. Links: Duplicate of CAS-323 (newer, superset: adds the repoint-then-CachedForLoad audit). Defect itself still present..
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: duplicate -> duplicate (high), unchanged.
Size: S (unchanged). Estimate: 4–7 h within CAS-323.
Assessment: size S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: merge into CAS-323: Carry the deterministic concurrent-repoint acceptance criterion into the task that also audits MergeTree read-after-write callers. (merge target: CAS-323; no status or dependency changed, the merge is for the owner)
Finding: Cold followers share the path-only future and its errors. Full manifest identity belongs in the in-flight key.
Remaining work: In CAS-323, key the in-flight futures by the path and full resolved `ManifestId` (`Primitives/CasTypes.h:152–168`). Use that key for insertion and scoped erasure, retaining same-manifest sharing and error propagation. A post-wait ID check is smaller but still shares the old future's exception and delays M2 behind M1. Keep the retained view's resolve-first validation and existing freshness modes.
Links: Same fix as CAS-323, which adds the caller audit. No blocking delivery dependency. Candidate for one stabilization commit under CAS-323. Keep cache seeding work in CAS-176.4 and CAS-113 separate.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-182
---
<!-- COMMENTS:END -->
