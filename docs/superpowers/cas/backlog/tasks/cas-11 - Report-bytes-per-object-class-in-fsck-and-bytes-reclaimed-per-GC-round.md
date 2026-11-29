---
id: CAS-11
title: Report object-class bytes and bytes reclaimed by GC
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:fsck'
  - 'area:observability'
  - 'area:gc'
  - 'complexity:medium'
  - 'confidence:solid'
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
  - src/Interpreters/ContentAddressedGarbageCollectionLog.h
priority: low
type: enhancement
ordinal: 17000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators cannot attribute pool storage use or see bytes reclaimed per GC round.

**Example.** The gap between bucket usage and fsck body bytes has no complete class breakdown.

**Goal.** Report observed bytes by class and deleted blob bytes per round.

**Details.**
- The old claims that fsck walks every plane and that only blob bytes are counted are false. Current fsck also counts intent bytes and `namespace_janitor_pending_bytes`; it does not scan all GC and staging prefixes. `Tools/CasFsck.cpp:581,1151,1449`.
- Historical context (corrected above where needed): The earlier `FsckReport::physical_bytes` summed only blob bodies (`CA/Tools/CasFsck.cpp:746`, HEAD top-ups `:760`, `:1075`); `.meta`,
manifests, ref logs, snapshots, `_ckpt`, run files, fold seals, GC state and staging keys were not all counted. Current `physical_bytes` includes intent bytes, but not a separate class breakdown. Another
byte counter is `namespace_janitor_pending_bytes`. Every `cas_gc_log` counter is an object count
(`src/Interpreters/ContentAddressedGarbageCollectionLog.h:38-49`), so "how many bytes did this round reclaim" has no answer.
A bucket-total versus `physical_bytes` gap cannot be attributed to any class. Fsck does not walk every plane; a full per-prefix breakdown may need additional requests. Incomplete MPU parts and `_probe/` debris are the narrow case in `#mpu-and-probe-debris-unaccounted`.
A per-table reclaim forecast is explicitly out of scope; it needs a sharing-model spec first.

Provenance: BACKLOG/operability-and-introspection.md#byte-accounting-blobs-only-and-preview-size-units first half (2031-triage CAS-123); related #mpu-and-probe-debris-unaccounted (u09-oper-c); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The fsck summary line and SQL row report bytes for each object class the scan walks
- [ ] #2 `system.cas_gc_log` round rows carry the bytes of blobs deleted in that round
- [ ] #3 `operations/monitoring.md` states which classes each byte figure covers
- [ ] #4 FSCK output shows body count, body bytes, `.meta` count and `.meta` bytes, and a gtest on a small pool asserts the four values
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
Merged from CAS-73 (archived): the body/`.meta` split is the number the `.meta` fold decision (DRAFT-8) needs. The former marker protocol gave every fresh or adopted blob a `.meta` sibling, so `.bin`/`.mrk*`/`primary.idx` cost two objects each; `FsckReport` already has the pairing advisories `meta_without_body`/`body_without_meta` and the body/meta partition in `CasFsck.cpp` (2031-triage CAS-117). Provenance of the merged item: BACKLOG/performance.md#per-blob-meta-sibling-object-count.

First recorded: 2026-08-21 (b96f3805036, by 'byte-accounting-blobs-only-and-preview-size-units')

Blocks CAS-289.3 (CAS Grafana dashboard v2): see docs/superpowers/specs/2026-09-30-cas-grafana-dashboards-design.md §8.

CAS-289.6 asks for the same per-class bytes (plus counts) on a per-round surface the dashboards can read.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 ContentAddressedGarbageCollectionLog.h has no bytes field; fsck bytes not rechecked beyond that. Changes: none. Would settle it: whether FsckReport now has per-class bytes; the kFsckFields list was not read in full.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 20–30 h.
Assessment: size M, estimate 20–30 h (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Add a covered-class fsck inventory and count acknowledged blob body bytes at the exact-delete settlement point.
Finding: HEAD already counts intent bytes. Marker bytes and typed inventory are absent; exact delete HEAD already carries body size.
Remaining work: Define stable numeric fields for observed bodies, legacy markers, intents, manifests, and each parsed namespace family, with an explicit coverage contract from CAS-9. Sum at existing LIST/HEAD observation points once per key and count the marker inventory before any fix removes it. Keep the current `physical_bytes` definition for each supported line and keep the janitor subset out of additive totals.
Links: Coordinate inventory coverage with CAS-9 and terminology with CAS-12. CAS-73 is absorbed. CAS-289.3 and CAS-289.6 consume the signals. CAS-120 covers probe debris and CAS-119 covers incomplete multipart parts.
Owner questions: 1. Should the first inventory release cover existing scan observations only or include an explicit deeper scan of GC and staging prefixes? Recommend the existing observations with coverage labels; the estimate assumes that choice.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-11
---
<!-- COMMENTS:END -->
