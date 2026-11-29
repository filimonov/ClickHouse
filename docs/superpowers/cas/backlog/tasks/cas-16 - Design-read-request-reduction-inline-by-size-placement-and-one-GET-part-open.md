---
id: CAS-16
title: Design fewer object-store requests when opening parts
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:read-path'
  - 'complexity:large'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'needs:measurement'
  - 'origin:review'
  - 'theme:parity'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f9
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
priority: medium
type: design
ordinal: 22000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Design a way to reduce object-store requests for part reads and writes. Consider placing small files inside the manifest and opening a part with one metadata GET.

**Why.** Each separate blob costs a GET to read. The wide insert measured about 239 PUTs per part.

**Goal.** Choose and measure a placement rule and state a realistic part-open request target.

**Details.**
- CAS part reads pay one GET per blob. `partFileMustStayBlob` chooses which file types may be inlined, under a fixed `INLINE_CAP = 1 MiB`; it is not a size-based placement rule or setting. The old `R/ContentAddressedTransaction.cpp:67` and `:100` pointers are now `ContentAddressedTransaction.cpp:90` and `:129`.
- Scope B121/B202: consider dropping the file-type predicate and inlining below ~512 KiB, while keeping a `.bin` carve-out. Weigh the wide-part medium-column regression and cut per-blob GET cost. Decide whether the threshold is a setting or constant.
- Folding marks and minor streams into the manifest could also reduce PUTs. More inline data reaches the aggregate 16 MiB cap, which has no spill path (`formats-and-storage.md#manifest-inline-budget-no-spill`; see `CAS-257`).
- A one-GET target must distinguish a recovered namespace from cold ref recovery and blob reads. Related, not superseding: audit F9 (part-folder view rebuilds), F15/F16 (directory-probe LIST, #2439). The opt-in file-cache disk covers re-read-heavy workloads. See `CAS-25`, `CAS-80`, `CAS-321`, and `CAS-321.7`.
- Provenance: `BACKLOG/performance.md#read-write` [B121/B202/one-GET-open] and `#writepath-candidates-post-stage1` item 3. An orphaned 2026-08-04 triage finding on `DownloadPart`/relink-fetch read cost confirmed it. Verified 2026-09-26 against `aefe80eba98` and `0dbbd797792`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Pick the inline rule, including threshold, carve-outs and setting versus constant. Measure PUTs, GETs and wall time before and after on wide insert and a read benchmark.
- [ ] #2 State whether format v1 readers accept the placement unchanged (decision-4), and how it interacts with the 16 MiB cap.
- [ ] #3 Measure per-part GETs on open at current HEAD and state the target.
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
First recorded: 2026-09-26 (0bf85b2d3ee, by 'B121/B202/one-GET-open')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedTransaction.cpp:73 partFileMustStayBlob (file-type predicate) and :112 constexpr INLINE_CAP = 1 MiB are still in place; no size-based placement or setting found. Changes: removed non-label '>-'; label 'docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget…' moved to references; label 'docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget…' moved to references; impact:cost. Links: related: audit F9, F15/F16, issue 2439; decision-4 governs format compatibility. Pointers stale: ContentAddressedTransaction.cpp:67 and :100 are now :73 and :112.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 6–8 days design gate.
Assessment: size L, estimate 6–8 days (bucket 2w), complexity high, risk medium, certainty high.
Recommendation: schedule: Benchmark bounded inline placement against the current write path and make the one-GET target specific to eager metadata on a recovered namespace.
Finding: One manifest GET excludes cold ref recovery and blob reads. Placement needs bounded staging and full-manifest demotion.
Remaining work: Use the existing yardstick's `wide_insert`, `attach_200` and `select_subset` as starting cards (development tree `utils/cas-yardstick/README.md:82–96)). Pin layout, part count, policy and cache state. Measure recovered namespace/cold decode, fully cold restart, warm reopen and first subset read separately, including forced wide and compact, projections, large indexes, and unique vs repeated contents.
Links: CAS-321 stage 5 and CAS-321.7 consume the measurements, and CAS-25 depends on this design. CAS-257 must cover aggregate placement before rollout. CAS-80 overlaps the same classifier with a different immediate objective.
Owner questions: 1. Is the target one metadata GET after namespace recovery for bounded parts, or a separate full-cold budget that includes ref replay? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-16
---
<!-- COMMENTS:END -->
