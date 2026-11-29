---
id: CAS-56.1
title: "Identify the exact damaged CAS control object"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:soak'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.h
parent_task_id: CAS-56
priority: medium
type: enhancement
ordinal: 67000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker may report a namespace as unchecked without identifying a damaged control object.

**Example.** A corrupt `_ckpt` can produce an `unchecked` result instead of a typed object finding.

**Goal.** Report the exact key and damage class while preserving inconclusive outcomes.

**Details.**
- Some stream and seal failures already identify an exact key. A catalog or state decode can stop the scan. Preserve transport, timeout, compatibility and moving-cut outcomes separately.
- Historical task detail and provenance follow:

Today a namespace whose `_ckpt` or replay throws is recorded as `unchecked`, keyed by the namespace stream prefix, with the exception text
(`CA/Tools/CasFsck.cpp:705-712`; late recheck `:127-155`). That does not say which object is damaged or how.
An ABSENT `_ckpt` is a legal state that triggers cold recovery; a CORRUPT one is not, and the operator must tell them apart.
Add per-object classes: present-and-undecodable, absent, decodable-but-inconsistent, naming the exact key, for `_ckpt`, fold seal,
`gc/state`, `cas/ref_catalog` and `_pool_meta`. `_pool_meta` needs the raw open from `dr-tools-raw-open-without-pool-meta`, because a
damaged `_pool_meta` today stops fsck before it starts (`PoolMeta::createOrValidate`, `CA/Pool/CasPoolMeta.cpp:106`).

Provenance: BACKLOG/operability-and-introspection.md#damaged-object-repair item 1 and #pool-meta-bootstrap-blocks-dr-tools (b); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 fsck `--detail` prints one row per damaged control object with its exact key and one of the three classes
- [ ] #2 A test damages each of the five object kinds and asserts the class; an absent `_ckpt` is not reported as damage
- [ ] #3 The summary line and the SQL row count damaged control objects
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `_pool_meta` is 2026-06-02 (cafc256906e); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 CasFsck.h:56 still lumps an undecodable body into the unchecked bucket; no per-object damage class found in CasFsck.h/.cpp. Changes: none. Would settle it: full read of FsckClass list for a damage class.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3–4.5 working days.
Assessment: size M, estimate 3–4.5 working days (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Add typed findings for the four mounted-scan objects and use the explicit diagnostic open from CAS-56.2 for pool metadata.
Finding: Seal failures partly have exact keys. Checkpoints lack typed rows. Catalog and state decode can stop the scan.
Remaining work: At the exact materialized-read boundaries for checkpoint, catalog, state and seal, record required absence, present-but-undecodable bytes, or decoded inconsistency against the observed authority. Classify by read/decode/validation stage and typed outcomes, without parsing exception text. Preserve distinct timeout, transport, unsupported generation and moving-cut outcomes.
Links: CAS-56.2 gates the pool-meta part. This unblocks CAS-56.4 and CAS-56 and supplies evidence for CAS-32. Coordinate partial-scan reporting with CAS-9 and CAS-55. Full matrix is too broad for a stabilization commit.
Owner questions: 1. Should a known older generation that needs migration print a separate compatibility verdict (recommended), or count as present-but-undecodable for this tool?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-56.1
---
<!-- COMMENTS:END -->
