---
id: CAS-648
title: >-
  GC rebuild and the regular round treat a precommit with a missing manifest
  body the same way, and FSCK reports it
status: To Do
assignee: []
created_date: '2026-12-18 21:59'
labels:
  - 'area:gc'
  - 'area:fsck'
  - 'impact:operability'
  - 'complexity:small'
  - 'risk:medium'
  - 'confidence:solid'
  - 'origin:review'
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
priority: low
type: bug
ordinal: 751000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A live precommit record whose part manifest body is absent is handled differently by the two GC paths, and `SYSTEM CAS FSCK` does not report it.

The state is rare. No writer path makes a precommit record durable before its manifest body exists: `stageManifest` returns an id only after the body is stored, and `precommitAdd` follows it on every path (ordinary write, repoint, relink, `ATTACH`, packed parts). No deleter removes a body under a live precommit. So the state arises only when the object store loses an acknowledged object, on pools written by pre-release builds older than 2026-07-26 (writer cleanup under an ambiguous precommit append), and in tests that append the record directly.

Behaviour at `antalya-26.8` `8d82ccf86e4c` (the same at the head of pull request 3144, `5c6e4e228e69`):
- Regular fold (`Gc/CasGc.cpp` near 4390): holds the fold barrier; skips the precommit when its build is no longer in flight by the durable watermark floor (`buildPrefixEligibleUnderFloor`).
- Rebuild (`Gc/CasGc.cpp` near 6626; near 7437 at the 3144 head): refuses always, with no floor check. A precommit that the fold already skipped keeps blocking every rebuild until the server of the writer mounts the table again and its stale-precommit sweep removes the record. For a server that never returns only `SYSTEM CAS DROP POOL MEMBER` clears it.
- FSCK (`Tools/CasFsck.cpp` near 1313): walks committed refs only. It does not report a live precommit with an absent body, and it labels a present precommit body as pre-precommit debris in `manifests_unreferenced`.
- The skip event of the fold carries the reason `WriterDead`, which is wrong after a promote.

Wanted:
1. The rebuild uses the same floor check as the fold before it refuses. The base already uses this predicate in the trimmed-but-live pass of the rebuild, so no new rule is added.
2. FSCK walks live precommits next to committed refs, counts their bodies as owned, and reports an absent body as a finding labelled with namespace, ref and "(precommit)".
3. The skip event gets a reason that is true after a promote as well as after an abandon.

The comments, the anomaly reason, the rebuild refusal message and the doc row that named "a writer still uploading the manifest" as the cause are corrected separately on branch `fix/antalya-26.8/cas-review-followups`. Analysis with file and line for every writer path, deleter and consumer: `tmp/intro/followup/PRECOMMIT-PREMISE.md` (local to the development machine).

Owner decision 2026-12-18: a corner case, not urgent; fix the texts now and keep this as one task.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A rebuild of a pool with a missing-body precommit of a retired build completes, counts nothing for that owner, and emits one skip event
- [ ] #2 A rebuild still refuses when the build of the missing-body precommit is above the floor
- [ ] #3 FSCK reports a live precommit with an absent body as a finding, and does not count a present precommit body as unreferenced
- [ ] #4 The fold's skip event reason is true after a promote and after an abandon
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
