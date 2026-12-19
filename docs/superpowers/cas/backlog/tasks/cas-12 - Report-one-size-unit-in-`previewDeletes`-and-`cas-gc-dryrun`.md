---
id: CAS-12
title: Use one size unit in garbage-collection previews
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:tooling'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - programs/disks/CommandCaGcDryRun.cpp
priority: low
type: bug
ordinal: 18000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The dry-run report mixes blob sizes with and without the header.

**Example.** With the default 256-byte header, two candidate rows can use different units.

**Goal.** Report sizes in a consistent unit.

**Details.**
- The historical `retiredLogicalSize` pointer below is stale. Current `previewDeletes` uses `observed->size` and `rec.size`; the condemnation path subtracts `blob_header_len`.
- Historical task detail and provenance follow:

`Gc::previewDeletes` (`CA/Gc/CasGc.cpp:4608`) stores the raw HEAD size, header included, for zero-in-degree candidates
(`:4645`) but the payload-only stored size for retired-in-snapshot rows (`:4671`, written through `retiredLogicalSize`,
`:286`). `clickhouse-disks cas-gc-dryrun` prints the column raw (`programs/disks/CommandCaGcDryRun.cpp:47`), so a sum
mixes units by `blob_header_len` (256 by default) per condemned row. Diagnostic-only command; one-line fix.

Provenance: BACKLOG/operability-and-introspection.md#byte-accounting-blobs-only-and-preview-size-units second half (2031-triage CAS-123); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every `PreviewEntry::size` uses the same unit, or both physical and logical sizes are carried
- [ ] #2 A test with one candidate of each kind checks the sizes agree in unit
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

Identifier trace: the earliest docs mention of `previewDeletes` is 2026-06-13 (b9e64af811a); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 5fc30db219d3; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

The base already has 74 of the 83 added lines of the source commit. Source commit `348576a8a8fb` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:18
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Gc/CasGc.cpp:5338-5339 stores raw HEAD observed->size for zero rows; condemned rows use rec.size; condemn path strips blob_header_len (CasGc.cpp:2244). Changes: none. Pointers stale: CasGc.cpp:4608/4645/4671 and retiredLogicalSize :286 no longer exist; previewDeletes is now at ~:5305. Would settle it: whether rec.size is payload-only for every condemned row (producer not traced).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 2–4 h.
Assessment: size XS -> S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Restore the pool envelope length on candidate and pending rows at preview time and keep the existing TSV layout.
Finding: Zero rows use raw HEAD size, candidate and pending use payload size, and standing already reports stored intent bytes.
Remaining work: For candidate/pending add the persisted pool header length to `rec.size` at `Gc/CasGc.cpp:5350`, checking overflow from a corrupt persisted value. Keep the current zero-row and intent sizes. Document `PreviewEntry::size` at `Gc/CasGc.h:481–489` and the dry-run entry at `docs/en/antalya/cas/operations/debugging.md:363` as stored object bytes, with the condemned size tied to the stored incarnation.
Links: No prerequisite. Shares stored-byte terminology and the pool envelope conversion with CAS-11, with independent implementation. Good single-commit stabilization candidate.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-12
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Dry-run sizes mix two units.
Exposure: Operators reading `cas-gc-dryrun`.
Fix: 2-4 h.
Effect on this task: The 26.6 backport is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
