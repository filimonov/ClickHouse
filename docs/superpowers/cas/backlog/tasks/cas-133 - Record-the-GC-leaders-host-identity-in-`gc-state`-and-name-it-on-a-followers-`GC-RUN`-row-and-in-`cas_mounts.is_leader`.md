---
id: CAS-133
title: "Identify the GC leader on follower results"
status: To Do
assignee:
  - '@k-morozov'
created_date: '2026-08-21'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:on-s3-format'
  - 'confidence:solid'
  - 'needs:spec'
  - 'origin:issue'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
  - 'ga-20261122:major'
milestone: m-7
dependencies:
  - CAS-132
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasGcStateFormat.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasServerRootFormats.h
  - src/Storages/System/StorageSystemContentAddressedMounts.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2211'
documentation:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/README.md
  - docs/en/antalya/cas/operations/debugging.md
priority: medium
type: feature
ordinal: 172000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A follower cannot name the server holding the GC lease.

**Example.** A manual GC run on a follower cannot report `leader_host`.

**Goal.** Publish advisory leader identity without changing lease ownership rules.

**Details.**
- Correction: `gc/state` now supports newer header generations, including generation 4. The v1 statement below describes the earlier release baseline.

Historical evidence and implementation context:

A follower cannot name the GC leader: `GcLease` is `{owner, seq}` with `owner` a random per-process UInt128
(`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasGcStateFormat.h:15-19`), and
`system.cas_mounts.is_leader` is filled only for the local mount, NULL on other servers' rows
(`src/Storages/System/StorageSystemContentAddressedMounts.cpp:52,203-210`).
Decided 2026-08-21 (user): add advisory `hostname` (plus `server_uuid`, `pid`) next to the protocol fields, as
`MountLease` already does (`Formats/CasServerRootFormats.h:47-52`), written at acquire and steal. `owner` stays the
random per-instance id: a restarted server is a new GC actor and must not resume the old lease.
Rejected (user): documenting a `clusterAllReplicas(system.cas_mounts) WHERE is_leader=1` discovery recipe as the contract.
`gc/state` is format v1 since 26.6.4 (decision-4): the new fields need a format version and a reader that accepts
both; the source's "pre-release, no compat scaffolding" is superseded.

Provenance: BACKLOG/gc.md#issue-2211-gc-run-follower-noop (fix bullets 2-4). Verified 2026-09-26 against d4be7f7045a and 0dbbd797792: `GcLease` has no identity field on either branch.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A follower's `GC RUN` row carries `leader_host` naming the lease holder
- [ ] #2 `system.cas_mounts.is_leader` is non-NULL for every row whose server matches the `gc/state` identity
- [ ] #3 A gtest decodes supported older `gc/state` versions, including v1 where supported, and the new format. Lease decisions ignore advisory fields.
- [ ] #4 The format change is recorded in the formats README with its upgrade order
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
First recorded: 2026-08-21 (50fa0d52a9f, by 'issue-2211-gc-run-follower-noop')

Issue #2211 is assigned to k-morozov (2026-09-26).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasGcStateFormat.h:15-19: GcLease is still {owner, seq} with no hostname/server_uuid/pid; depends on CAS-132 per its dependencies field. Changes: impact:operability. Pointers stale: CasGcStateFormat.h:15-19 matches; StorageSystemContentAddressedMounts.cpp:52,203-210 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–5 working days.
Assessment: size M, estimate 3–5 working days (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: schedule: Design the compatible state upgrade and peer-row semantics before implementing the two SQL surfaces.
Finding: Follower drops the final lease observation. Header 4 already exists, and a mount row needs a process-qualified match.
Remaining work: Under decision-4, define a new state header and capability/activation order. Keep decoding v1 and current v4, test old readers' refusal and enable new writes only after relevant readers and writers are upgraded or fenced. Coordinate `Formats/CasFormat.cpp:49–75` (currently baseline history for this class), the generation-4 floor and mount/migration/rebuild callers; preserve all existing cursor fields.
Links: CAS-132 supplies the follower outcome and can land independently first. CAS-291 consumes the mount-column semantics. Coordinate persisted activation with CAS-117 and keep the scheduler-health work in CAS-1 separate.
Owner questions: 1. Should activation require an explicit offline pool upgrade, or a gated reader-first rolling rollout? 2. For unmatched mount rows with a known incumbent, should `is_leader` be NULL, or 0 for an observed different process?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-133
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М10, gate G4: pool is operable and verifiable).
What a user meets: Errors are masked: `MEMORY_LIMIT_EXCEEDED` is retried until the end of the window and turned into code 210; `GC RUN` on a non-leader silently does nothing.
Trigger and evidence: Issue #2211 for the `GC RUN` case; the rest from the task study.
Workaround today: None recorded.
This task's part: Records the GC leader's host identity so a follower's `GC RUN` row and `cas_mounts.is_leader` can name it (issue #2211). Other tasks of the item: CAS-341, CAS-132.
Needs: Just the work.
---
<!-- COMMENTS:END -->
