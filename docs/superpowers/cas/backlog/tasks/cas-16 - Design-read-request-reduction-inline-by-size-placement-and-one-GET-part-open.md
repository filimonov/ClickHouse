---
id: CAS-16
title: 'Design read-request reduction: inline-by-size placement and one-GET part open'
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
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
Reads of CA parts pay one GET per blob; small files are inlined into the manifest only by a file-type predicate (`partFileMustStayBlob`, `R/ContentAddressedTransaction.cpp:67`) under a fixed `INLINE_CAP = 1 MiB` constant (`:100`), not by size and not configurable.
Scope (B121/B202): inline by size (drop the file-type predicate, inline below ~512 KiB), weigh the wide-part medium-column regression, keep a `.bin` carve-out; cut per-blob GET cost; one-GET part open.
Stage-1 write-side view: ~239 PUT per part on the wide insert; folding marks and minor streams into the manifest would cut PUTs too. First confirm whether the threshold should be a setting or stays a constant.
Raising the inline share hits the aggregate 16 MiB inline cap, which has no spill path (`formats-and-storage.md#manifest-inline-budget-no-spill`).
Related, not superseding: audit F9 (part-folder view rebuilds), F15/F16 (LIST on directory probes, #2439). The opt-in file-cache disk covers re-read-heavy workloads.

Provenance: BACKLOG/performance.md#read-write [B121/B202/one-GET-open] + #writepath-candidates-post-stage1 item 3; an orphaned 2026-08-04 triage finding (DownloadPart/relink-fetch read cost) folded in as confirmation. Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A design picks the inline rule (size threshold, carve-outs, setting vs constant) with measured PUT/GET counts and wall time before and after on the wide-insert and a read benchmark
- [ ] #2 The design states whether readers of format v1 accept the new placement unchanged (decision-4) and how it interacts with the 16 MiB aggregate cap
- [ ] #3 Per-part GET count on open is measured on current HEAD and the target is stated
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
