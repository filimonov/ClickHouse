---
id: CAS-272
title: Handle unknown manifest versions during relink
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 21:20'
labels:
  - 'user-impact:low'
  - 'area:replication'
  - 'area:formats'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
priority: low
type: bug
ordinal: 337000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A future mixed-version pool may reject a relink when the receiver cannot read a manifest.

**Example.** An unknown critical key raises `UNKNOWN_FORMAT_VERSION`, which the receiver rethrows.

**Goal.** Decide a safe compatibility path before a mixed-generation pool is supported.

**Details.**
- `prepareAdoptFromManifest` (`CA/ContentAddressedMetadataStorage.cpp:2344`) degrades to a byte fetch only for `CORRUPTED_DATA` (`:2395`) and rethrows `UNKNOWN_FORMAT_VERSION`, which `decodePartManifest`'s header gate and the critical-key rule (`CA/Formats/CasTextFormat.cpp:320-322`) both raise. The sibling `CA/Pool/CasRefLedger.cpp:191` accepts both. Not reachable today: relink needs the same pool UUID and `_pool_meta` is exact-generation gated. It becomes reachable when a release admits a mixed-generation pool, so land it before the format-version rollout (CAS-117).
- Provenance: BACKLOG/replication.md#relink-fallback-unknown-format-version (2031-triage CAS-043); should precede CAS-117 (CAS-117). Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The catch accepts `UNKNOWN_FORMAT_VERSION` alongside `CORRUPTED_DATA`
- [ ] #2 A test feeds a manifest with an unknown critical key and sees the byte-fetch fallback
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
First recorded: 2026-08-21 (3ff0301f261, by 'relink-fallback-unknown-format-version')

2026-12-01, stabilization: not taken as a small fix. Needs an owner decision (CAS-117), conflicts with the no-fallback rule, and the path is unreachable today. Evidence: tmp/stab/batch-01/DOSSIER-A.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedMetadataStorage.cpp:2479-2481 catch still rethrows unless code == CORRUPTED_DATA. Changes: label quick-win. Links: should land before CAS-117; note the fallback conflicts with the avoid-fallbacks rule only if it acts on unverified data (byte fetch re-verifies). Pointers stale: prepareAdoptFromManifest moved from :2344 to :2430.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 5–7 h + CI.
Assessment: size XS -> S, estimate 5–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: defer: Keep this as a narrow protocol compatibility change for a supported sender/receiver combination that can exchange offers with different manifest capabilities.
Finding: Unknown offer format still escapes before staging. Existing fetch tests force the exit and bypass decode.
Remaining work: With approval for the existing bounded byte re-request to handle this refusal, extend only the catch around `decodePartManifest` to include `UNKNOWN_FORMAT_VERSION`. Keep the unsupported manifest decoder rejection, mount and path validation, confirm exception, and uncertainty boundary. Propagate other errors, including any byte-fetch failure. Leave emitted formats, on-store versions and GC rules intact.
Links: CAS-117 sets which mixed capabilities are supported. This change can precede enabling such offers if selected, with no dependency on the pool implementation for the synthetic test. CAS-123 owns confirm telemetry.
Owner questions: 1. Should the next supported mixed-capability relink protocol use the existing byte re-request for an undecodable offer, or suppress incompatible offers through manifest-capability negotiation and keep this error visible?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-272
---
<!-- COMMENTS:END -->
