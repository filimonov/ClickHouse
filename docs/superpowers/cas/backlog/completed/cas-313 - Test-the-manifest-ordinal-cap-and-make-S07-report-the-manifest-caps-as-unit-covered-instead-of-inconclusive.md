---
id: CAS-313
title: Cover the manifest ordinal limit and update S07
status: Done
assignee: []
created_date: '2026-09-26 14:44'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'area:soak'
  - 'area:write-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - src/Disks/tests/gtest_cas_part_write.cpp
  - utils/ca-soak/scenarios/cards/s06_s08_manifest_parts.py
priority: low
type: chore
ordinal: 392000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Add a unit test for the manifest ordinal limit and update the retired S07 message.

**Why.** The ordinal limit lacks a direct boundary test.

**Goal.** Name both cap tests in S07 after the missing test exists.

**Details.**

- S07 now skips with a retirement reason; its historical runs were inconclusive. The ordinal check is now at `CA/Pool/CasPartWriteTxn.cpp:678`.

Historically, S07's direct manifest-cap trip was unreachable through SQL: the cap is orders of magnitude above dev reach, and the full-scale
20,000-column probe did not finish in 20 minutes. Every historical S07 row in `RUN_HISTORY.md` was therefore `inconclusive` (last 2026-09-01).
The 256 MiB encoded-bytes cap is covered at unit level since `81b40ae0df2`
(`CASPartWriteTxn.ManifestCapEncodedBytesOverThrowsBeforeBodyWrite`, `src/Disks/tests/gtest_cas_part_write.cpp:2324`).
The ordinal cap (`kMaxManifestOrdinal`, checked at `CA/Pool/CasPartWriteTxn.cpp:619-621`) had no direct boundary test: it needs about 1e6
real `stageManifest` calls and has no injection point.

Provenance: utils/ca-soak/scenarios/BACKLOG.md#S07 manifest-cap fail-close (commit 81b40ae0df2) remaining sub-gap, and S01/S07 ci/full-scale attempt 2026-07-11; verified 2026-09-26 against 66087be0ffb (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6). S07's full-scale connection cost is CAS-104; the pre-encode cap check is CAS-258.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest drives `stageManifest` past `kMaxManifestOrdinal` through a test seam and asserts it throws before any body write
- [ ] #2 The retired S07 reason names the gtests that cover both caps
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
2026-11-30: closed as a duplicate of CAS-509; all details moved there.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: kMaxManifestOrdinal is checked at Pool/CasPartWriteTxn.cpp:644; no gtest under src/Disks/tests references it for stageManifest (only gtest_cas_gc_shard_plan.cpp:235 uses it as a modulus). Changes: none. Pointers stale: task cites CasPartWriteTxn.cpp:619-621; the check is now at :644-646.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> duplicate (high), CHANGED: CAS-509 explicitly owns the missing ordinal test and the retired S07 coverage text.
Size: S (unchanged). Estimate: 3–5 h within CAS-509.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: merge into CAS-509: Keep S07 retired and carry the exact ordinal boundary and no-write assertions into the existing manifest-cap test task. (merge target: CAS-509; no status or dependency changed, the merge is for the owner)
Finding: S07 already skips. CAS-509 owns the missing ordinal boundary and the retirement message.
Remaining work: Under CAS-509, add `CASPartWriteTxn.StageManifestOrdinalCap` to `gtest_cas_part_write.cpp` next to the per-build ordinal test. Seed one fixture's private counter at the cap through a narrow friend test accessor.
Links: CAS-509 is the same fix and already includes the S07 wording. CAS-258 owns earlier preflight of the encoded-byte limit. CAS-104 owns Wide-part connection and merge attribution and can proceed independently with a separate workload.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-313
---
<!-- COMMENTS:END -->
