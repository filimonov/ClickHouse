---
id: CAS-264
title: Reclaim and report stale S3 staging objects
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:write-path'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:cost'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasServerRoot.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
priority: low
type: enhancement
ordinal: 329000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Stale staging objects can remain in object storage and add cost.

**Example.** With `staging_backend=s3`, a lost staging deletion can leave objects until a later mount sweep.

**Goal.** Periodically reclaim safely retired staging objects and report their count and size.

**Details.**
- Current review: ContentAddressedMetadataStorage.cpp:929 calls sweepOwnMountStaging at mount; CasServerRoot.cpp:2287-2312 filters by writer epoch.
- Correction: The old abort claim is obsolete: abort cleanup was added in PR A. A writer-epoch filter protects live objects; an age filter alone does not establish ownership. A restart only attempts predecessor cleanup, which can fail.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - Earlier, with opt-in `staging_backend=s3`, an aborted transaction left its staging objects in place on purpose (they are re-readable publication sources).
  - `sweepOwnMountStaging` (`CA/Pool/CasServerRoot.cpp:1804`) has one call site, at mount start (`CA/ContentAddressedMetadataStorage.cpp:893`), so the review expected debris of every killed `INSERT`, failed mutation and aborted `MOVE` to accumulate for the whole uptime.
  - GC never lists `staging/`, and fsck uses the same prefix, so it is not reported as `unaccounted`.
  - A dead member's staging is drained by `SYSTEM CAS DROP POOL MEMBER`.
  - It was off by default; the earlier review expected every restart to clear it.
  - Provenance: BACKLOG/formats-and-storage.md#s3-staging-reclaim-only-at-mount-start (2031-triage CAS-081); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A bounded periodic sweep reclaims safe predecessor epochs under `staging/<server_root_id>/`. Protect in-flight objects.
- [ ] #2 Staging object count and bytes appear in a system table or fsck output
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
- First recorded: 2026-08-21 (55c650b8635, by 's3-staging-reclaim-only-at-mount-start')

- 2026-10-14: abort now deletes staging (PR A https://github.com/Altinity/ClickHouse/pull/2566). A periodic sweep can delete keys below the live epoch (PR B https://github.com/Altinity/ClickHouse/pull/2567 key layout). The remaining leak is killed or crashed writers until restart.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Cas::sweepOwnMountStaging has one call site, ContentAddressedMetadataStorage.cpp:926 (mount start); defined at Pool/CasServerRoot.cpp:2274. Changes: impact:cost. Pointers stale: CasServerRoot.cpp:1804 is now :2274; ContentAddressedMetadataStorage.cpp:893 is now :926; CA/ prefix means ContentAddressed/..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the epoch filter covers predecessor debris, while the same-epoch leak that motivated the task needs explicit ownership evidence.
Size: S -> M (label updated). Estimate: 2–3 days + gates.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Define periodic predecessor cleanup and inventory first, and scope any same-epoch reclamation to an explicit terminal handoff.
Finding: Epoch cuts protect writers and reclaim predecessors. Lost deletes in the live epoch need terminal ownership proof.
Remaining work: Give writable S3-staging mounts a bounded periodic maintenance path independent of pool GC leadership (`ContentAddressedMetadataStorage.cpp:932–949` starts that scheduler only when GC is enabled). Own and join it with the mount lifecycle, outside mandatory renewal and remount locks.
Links: CAS-369 supplies the shipped epoch layout and abort cleanup. CAS-369.1 covers incomplete multipart uploads separately. CAS-433 concerns complete retired-pool erasure and cannot establish live-epoch transaction ownership.
Owner questions: 1. Is periodic predecessor cleanup plus inventory sufficient, or must the first delivery recover lost deletes within the same live epoch? Recommend predecessor cleanup and inventory first. 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-264
---
<!-- COMMENTS:END -->
