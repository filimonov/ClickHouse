---
id: CAS-323
title: Keep cold part-folder views matched to their manifest
status: Done
assignee: []
created_date: '2026-09-30 08:15'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:low'
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'ga-20261122:major'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2440#issuecomment-5867885153'
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp
priority: low
type: bug
ordinal: 409000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A cold-build follower could receive a view for a different manifest.

**Example.** A reader resolving `M2` could join a build for `M1`.

**Goal.** Ensure each follower receives the view for its resolved manifest.

**Details.**
- The following describes the historical defect. Current builds key by both ref and manifest identity.

- A follower of a cold `CachedForLoad` build returns the leader's view without comparing `manifestId` with its own `resolved->manifest_id` (`Parts/PartFolderAccess.cpp`, `buildView`: `return future.get()`; antalya-26.6 @61d24118251 line 258). The in-flight map is keyed by `PartRefKey::cacheKey` only. The warm path in `getView` does compare (line 173).
Schedule: reader A resolves ref R to M1 and starts the build; the node repoints R to M2 and erases the retained view; reader B resolves R to M2, joins A's build, gets and retains the M1 view. The next access sees the id mismatch and rebuilds, so the exposure is the calls that join one in-flight manifest GET.
All three actors are threads of the namespace's owner node; no second writer is involved.
Not introduced by https://github.com/Altinity/ClickHouse/pull/2440: the single-flight path came with the Parts layer (9d08bc07f12) and the PR does not touch `Parts/`. `CachedForLoad` is documented as stale-tolerant; reads that need freshness use `ForceFresh`, which does not coalesce.
Open question that decides the priority: does any MergeTree path repoint a part ref in place and then read the same part through `CachedForLoad` while another thread's cold build of that ref is in flight (a writer missing its own file)? Not verified.
Fix shape: the follower compares the received view's `manifestId` with its `resolved->manifest_id` and builds its own view on mismatch (or key the in-flight map by `(cacheKey, ManifestId)`). About five lines.
Provenance: AI audit comment on PR #2440, https://github.com/Altinity/ClickHouse/pull/2440#issuecomment-5867885153, checked against the code 2026-09-30.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The write paths that repoint a part ref in place are listed, with the freshness mode of every read that follows them on the same thread; the read-your-writes question is answered with file:line
- [ ] #2 A follower never returns or retains a view whose manifest id differs from the id it resolved
- [ ] #3 gtest: block the M1 manifest GET, repoint the ref to M2, start a second CachedForLoad read, release M1; the second read observes M2
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Parts/PartFolderAccess.cpp:262-263 follower returns future.get() with no manifestId comparison; inflight map keyed by key.cacheKey() (:253). Changes: none. Links: CAS-182 is a duplicate of this task; keep this one.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Coalesce cold builds by the resolved manifest identity and pin the same-ref repoint with a deterministic test.
Finding: A cached follower can miss the sidecar ATTACH just wrote. Key the flight by full resolved manifest ID.
Remaining work: In `PartFolderAccess.h/.cpp`, key insertion, lookup and scoped erasure by `PartRefKey::cacheKey` plus full `ManifestId` (`Primitives/CasTypes.h:152–168)). Checking after the wait would still propagate M1's exception or delay M2 behind M1. Preserve same-ID sharing, exception propagation, resolve-first retention and the fresh-mode bypasses.
Links: CAS-182 is the duplicate. No prerequisite. CAS-176.4 and CAS-113 concern cache seeding and can proceed separately.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-323
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М15, gate G1: no silent wrong result or data loss).
What a user meets: A cold read can get another part's manifest for one call, which looks like a file that was just written going missing.
Trigger and evidence: Issue #2514.
Workaround today: None recorded.
This task's part: A single-flight follower in `CachedPartFolderAccess::buildView` checks the view against its own resolved manifest id (issue #2514); small, 6-8 h.
Needs: Just the work: small, 6-8 h.
---
<!-- COMMENTS:END -->
