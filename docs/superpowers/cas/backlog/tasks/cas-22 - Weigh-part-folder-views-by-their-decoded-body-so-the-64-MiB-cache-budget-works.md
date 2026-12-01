---
id: CAS-22
title: Count decoded part-folder views against the cache budget
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-01 00:48'
labels:
  - 'user-impact:high'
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
  - 'stab-20261201:skipped'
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
**Problem.** The part-folder cache understates its memory use. Its 64 MiB budget does not limit decoded view bodies as intended.

**Example.** A view with a large inline manifest is charged only 256 bytes, just like an empty one.

**Goal.** Charge each retained view for its decoded body and report a useful cache size.

**Details.**
- `PartFolderView::estimatedBytes` returns `256 + manifest_size` (`R/Parts/PartFolderAccess.cpp:132-136`, now `Parts/PartFolderAccess.cpp:139-143`). Both producers pass `.manifest_size = 0` (`R/Pool/CasRefLedger.cpp:353`, `:385`, now `Pool/CasRefLedger.cpp:448`, `:483`).
- The 64 MiB budget becomes a 262,144-entry cap, above the actual 10,000-entry cap. `CASPartFolderCacheBytes` reports the same fiction. The oversized-entry bypass (`PartFolderAccess.cpp:197`, now `:199`) cannot fire, so `CASPartFolderViewOversizedBypasses` stays zero.
- The unit test hand-feeds `manifest_size=1000` (`gtest_cas_part_folder_view.cpp:50`), hiding the bug. This concerns memory accounting, not correctness of data.
- Estimate entry storage, path bytes and inline bytes, plus fixed view/key overhead. Charge the shared body to each retaining view so eviction from the decode cache does not remove its charge. See `CAS-285`, `CAS-176.4`, `CAS-113`, and `CAS-297`.
- Provenance: `BACKLOG/performance.md#part-folder-cache-weight-always-256` (2031-triage `CAS-045`). Same family as `formats-and-storage.md#manifest-inline-budget-no-spill`. Verified 2026-09-26 against `aefe80eba98` and `0dbbd797792`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Derive view weight from the decoded body and remove the dead `manifest_size` field.
- [ ] #2 A gtest verifies a large inline body weighs more than an empty one. Verify an oversized view bypasses the cache and increments the counter.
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

2026-12-01, stabilization batch 2: implemented on the working branch (commit 952d2acf99f8) and REMOVED at the final review. Weighing a view by its decoded size changes cache behavior beyond the task: a view that fits the per-entry cap but exceeds the whole cache is inserted, evicts every older resident and then itself (a 2.4 KiB view flushes a 1 KiB cache with a 4 KiB per-entry limit; CA/Parts/PartFolderAccess.cpp:191, src/Common/LRUCachePolicy.h:231); the set must also be gated on the total budget, and explain must compare manifest identity on bypass (a stale view inserted after a concurrent repoint is reported as retained). Three behavior points to settle with tests: not a small fix. The implementation and its tests stay in the working branch history (the commit and its revert) for reuse. Evidence: tmp/stab/batch-02/final/FINAL-REVIEW-sol.md.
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
