---
id: CAS-22
title: Weigh part-folder views by their decoded body so the 64 MiB cache budget works
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:58'
labels:
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:cost'
  - quick-win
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
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp
  - docs/superpowers/cas/2031-triage.md#cas-045
priority: medium
type: bug
ordinal: 28000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`PartFolderView::estimatedBytes` returns `256 + manifest_size` (`R/Parts/PartFolderAccess.cpp:132-136`), and both producers pass `.manifest_size = 0` (`R/Pool/CasRefLedger.cpp:353`, `:385`). Every view weighs 256 bytes.
The 64 MiB byte budget degenerates to a 262,144-entry cap, above the real 10,000-entry cap. `CASPartFolderCacheBytes` reports the same fiction, and the oversized-entry bypass (`PartFolderAccess.cpp:197`) can never fire, so `CASPartFolderViewOversizedBypasses` is always zero.
The unit test hand-feeds `manifest_size=1000` (`gtest_cas_part_folder_view.cpp:50`), which hid the bug. Memory accounting only, no correctness impact.

Provenance: BACKLOG/performance.md#part-folder-cache-weight-always-256 (2031-triage CAS-045). Same family as formats-and-storage.md#manifest-inline-budget-no-spill. Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 View weight derives from the decoded body; the dead `manifest_size` field is removed
- [ ] #2 A gtest asserts a manifest with a large inline body weighs more than an empty one, and an oversized view bypasses the cache and increments the counter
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
First recorded: 2026-08-21 (c2af49103dc, by 'part-folder-cache-weight-always-256')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/CasRefLedger.cpp:429 and :464 still build the resolve result with .manifest_size = 0; Parts/PartFolderAccess.cpp:141 weighs a view 256 + manifest_size. Changes: impact:cost; label quick-win. Pointers stale: PartFolderAccess.cpp:132-136 is now :139-141; CasRefLedger.cpp:353,:385 are now :429,:464.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Charge each retained view for its decoded manifest and qualify byte eviction and oversized bypass through the real ref read path.
Finding: Both producers zero the weight input. The existing oversized test passes on the 256-byte constant.
Remaining work: Compute and store a weight once when constructing the immutable view. Reuse a CAS-local decoded-manifest estimate based on entry storage, path bytes and inline bytes, with a fixed view/key allowance. Preserve the decode cache's existing policy and charge the full shared body to each retaining view, so eviction from the decode LRU does not reduce the view's charge.
Links: No prerequisite. CAS-285 owns decode-cache sizing. Apply this accounting before qualifying CAS-176.4/CAS-113 seeding, which can retain more decodes. CAS-297 depends on meaningful sizing evidence for the default.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-22
---
<!-- COMMENTS:END -->
