---
id: CAS-273
title: Reuse replica data when moving parts to CAS
status: To Do
assignee: []
created_date: '2026-09-03'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:replication'
  - 'complexity:large'
  - 'touches:protocol'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
dependencies: []
references:
  - src/Storages/MergeTree/MergeTreePartsMover.cpp
  - src/Storages/MergeTree/DataPartsExchange.cpp
priority: medium
type: feature
ordinal: 338000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Replicas can upload the same part separately when moving it to CAS.

**Example.** Two replicas reach `TTL ... TO VOLUME 'cas'` together and both upload the part.

**Goal.** Design a safe way to reuse a part already held by another replica.

**Details.**
- Zero-copy `MergeTreePartsMover::clonePart` tries `tryToFetchIfShared` before copying (`src/Storages/MergeTree/MergeTreePartsMover.cpp:241-263`). A CA destination never takes that branch (`supportZeroCopyReplication()` is false for CAS, `DiskObjectStorage.h:54-58`), so when every replica hits `TTL ... TO VOLUME 'cas'` at about the same time, each one reads, hashes and uploads the same part; the losers pay the full cost and dedup away. Wanted: a CA hook at the same seam that reuses the fetch path's `getRelinkOffer`/`confirmExactRef` exchange (`src/Storages/MergeTree/DataPartsExchange.cpp:282`, `:432`) and adopts through `prepareAdoptFromManifest`, with a byte-clone fallback. Open: replica discovery (no cross-server index of ref holders), and whether the N-replica race needs an upload stagger. Builds on `b794a1517dd`. `same-pool-move-carry-refs` is the local leg.
- Provenance: BACKLOG/replication.md#move-to-ca-relink-from-replica; listed as known-missing by #zero-copy-parity-audit. Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A short design names how a mover finds a replica that holds the part and what happens when none does
- [ ] #2 An integration test with two replicas and a TTL move to CAS shows one replica uploads and the other relinks (zero new blob PUTs)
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
First recorded: 2026-09-03 (9be5befc3ec, by 'move-to-ca-relink-from-replica')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: MergeTreePartsMover.cpp:263 still calls only tryToFetchIfShared; no relink/CA hook in the mover on the checked branch. Changes: label needs:decision. Owner question: How does a mover find a replica holding the part, and is an upload stagger needed (AC1 design)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 5–7 d opportunistic.
Assessment: size L, estimate 5–7 d (bucket 2w), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Approve opportunistic peer relink or require upload coordination before designing the mover integration.
Finding: Keeper can name exact-part peers, but cannot identify CAS placement. Fetch has no relink-only moving target.
Remaining work: Prefer bounded Keeper exact-part candidate enumeration plus a capability-gated relink-only request to the existing authenticated exchange. Discovery is a hint. Advertise only the reserved writable pool and verify exact immutable part identity/checksums against the local move source. Make an explicit no-offer or known unsupported peer distinguishable before any byte body or write.
Links: Existing forced fetch is the prerequisite already present. CAS-274 owns the local same-pool leg and can share staging/ref-move tests. CAS-251 consumes the parity result. CAS-123 and CAS-186 touch confirmation and release behavior.
Owner questions: 1. Should concurrent first movers be allowed to clone independently after bounded clean misses, or must v1 coordinate one uploader per part and destination pool with Keeper takeover? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-273
---
<!-- COMMENTS:END -->
