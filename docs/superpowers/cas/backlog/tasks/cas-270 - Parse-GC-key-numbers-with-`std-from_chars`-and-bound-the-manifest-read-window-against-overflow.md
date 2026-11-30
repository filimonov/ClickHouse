---
id: CAS-270
title: Reject invalid GC numbers and overflowing blob read windows
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 21:50'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasTextFormat.cpp
priority: medium
type: bug
ordinal: 335000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Malformed GC keys and manifest sizes can pass unchecked numeric boundaries.

**Example.** A `-1` generation key parses as `UINT64_MAX`, and a successor calculation can wrap to `0`.

**Goal.** Reject invalid numbers and overflow before selecting a generation or reading a blob.

**Details.**
- Current review: Gc/CasGc.cpp:1976,2107,5686 use std::stoull; ContentAddressedMetadataStorage.cpp:2199-2216 adds offsets unchecked.
- Historical account and provenance (the earlier line numbers and claims reflect the recorded review):
  - Three GC key parses use `std::stoull` inside `catch (...)` (`CA/Gc/CasGc.cpp:1487`, `:1619`, `:4291`).
  - `std::stoull("-1")` returns `UINT64_MAX` without throwing, so a key `.../gc/gen/-1/...` parses as a generation; at the REBUILD site `max_gen + 1` (`:4300`) wraps to 0, a generation the code says must never collide with debris of the lost era.
  - The same bug was fixed elsewhere with `std::from_chars` (`fc89b827d74`).
  - Same class: `readBlobPayload` forms `location.offset + location.length` (`CA/ContentAddressedMetadataStorage.cpp:2116-2133`) from a manifest `size` parsed by `readU64Number` with unchecked `readIntText` (`CA/Formats/CasTextFormat.cpp:287-294`); a size near `UINT64_MAX` wraps the window to an immediate EOF (loud).
  - Fix on the CAS side, not in the upstream buffer.
  - Provenance: BACKLOG/formats-and-storage.md#numeric-parse-and-window-wrap (2031-triage CAS-037); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The three sites use `std::from_chars` and reject a sign or overflow; the REBUILD successor refuses to wrap
- [ ] #2 A manifest entry whose offset plus size overflows is refused as `CORRUPTED_DATA`
- [ ] #3 gtests cover a `-1` generation key and an overflowing size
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
- First recorded: 2026-08-21 (c2af49103dc, by 'numeric-parse-and-window-wrap')

2026-12-01, stabilization batch 2: the blob read window overflow moved to CAS-596 (taken there). The GC part is NOT a small fix: the proposed probe guard rejects a listed maximum of UINT64_MAX - 1 although one higher probe is representable, and a forced rebuild can still publish generation and round UINT64_MAX from a maximum of UINT64_MAX - 1, after which the regular round and the fold compute wrapped successors; these boundaries must be qualified together. Evidence: tmp/stab/batch-02/SPEC-REVIEW-r1-sol.md (CAS-270).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Gc/CasGc.cpp:1863, :1994, :5023 still use std::stoull; ContentAddressedMetadataStorage.cpp:2196/:2198/:2211 still form location.offset + location.length unchecked. Changes: impact:wrong-result. Pointers stale: CasGc.cpp:1487/:1619/:4291 (now :1863/:1994/:5023); ContentAddressedMetadataStorage.cpp:2116-2133 (now ~:2196-2211).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–7 h + CI.
Assessment: size S, estimate 5–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Harden the existing numeric boundaries in CAS with regressions for generation selection and both payload readers.
Finding: Both releases retain unchecked payload ends. REBUILD also wraps its above-max probes independently of the mint.
Remaining work: Reuse the canonical decimal parser through the layout layer at all three key sites. Preserve debris detection independently of numeric classification, and retain exact seal matching. Refuse generation exhaustion as `CORRUPTED_DATA` before publication, bound the above-max probes without wrapping, and check the regular fold successor through the same arithmetic guard.
Links: No declared dependency or blocker. Touches rebuild recovery near CAS-141 and CAS-32, with separate acceptance. Suitable for one stabilization PR commit on the target line.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-270
---
<!-- COMMENTS:END -->
