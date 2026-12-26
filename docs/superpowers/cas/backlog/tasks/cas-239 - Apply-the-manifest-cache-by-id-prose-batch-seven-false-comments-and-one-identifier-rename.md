---
id: CAS-239
title: Correct manifest cache comments and names
status: Done
assignee: []
created_date: '2026-09-03'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - 'area:read-path'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - docs/en/antalya/cas/operations/troubleshooting.md
  - src/Common/ProfileEvents.cpp
documentation:
  - >-
    docs/superpowers/cas/BACKLOG/docs-and-cleanup.md#manifest-cache-by-id-prose-batch
priority: low
type: chore
ordinal: 304000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Correct comments, documentation and identifiers for the manifest decode cache.

**Why.** The current wording can mislead maintainers and operators about cache behavior.

**Goal.** Describe the actual checks and cache behavior accurately.

**Details.**
- From the whole-branch review of the landed manifest-cache-by-id work (`14f423aea98`). Replacement text is in the source
section; each point is a literal edit. Sites at HEAD (unchanged on both branches):
1. `CA/Parts/PartFolderAccess.cpp:449-450` (`prepareEntries`) and 2. `CA/ContentAddressedTransaction.cpp:1238` (`createHardLink`):
"promote re-proves" is false; the promote gate requires a dependency proof per blob leaf and probes no blob.
3. `src/Disks/tests/gtest_cas_pool.cpp:169`: promote does not HEAD every blob leaf.
4. `CA/Parts/PartFolderAccess.h:63` `StrictValidate`: a `ForceFresh` resolve that skips the retained-view cache, nothing more.
5. `src/Disks/tests/gtest_cas_part_folder_access.cpp:229`: stale since `5973676fbad`.
6. `docs/en/antalya/cas/operations/troubleshooting.md:28`: name the manifest decode cache as the snapshot that can go stale.
7. `src/Common/ProfileEvents.cpp:939` `CASPartFolderManifestGets`: one GET per decode-cache miss.
9. Rename `force_fresh_validated_refs` (`ContentAddressedTransaction.h:166`) and `already_proven` (`.cpp:1651`) to `*_resolved`.

- Provenance: BACKLOG/docs-and-cleanup.md#manifest-cache-by-id-prose-batch points 1-7 and 9 (point 8 dropped as stale). Importer: copy the source section's 'Replace with' strings into the task's implementation notes, since the source file is deleted after import. Verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The seven comments and the doc row carry the replacement text from the source section
- [ ] #2 `force_fresh_resolved_refs` and `already_resolved` replace the old identifiers, and the `CAS*` gtest gate is green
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
First recorded: 2026-09-03 (77905eeca69, by 'manifest-cache-by-id-prose-batch')

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (1974849231d3). Both criteria are met. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ContentAddressedTransaction.h:196 still declares force_fresh_validated_refs (rename not done); 'promote re-proves' comment still in ContentAddressedTransaction.cpp:1415. Changes: none. Pointers stale: ContentAddressedTransaction.h:166 now :196; .cpp:1238 comment moved (promote re-proves now at :1415); the source section BACKLOG/docs-and-cleanup.md is deleted per task text, replacement strings are ….
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: Most prose sites and both identifiers remain; one helper comment is already corrected.
Size: S (unchanged). Estimate: 3 h + gates.
Assessment: size S, estimate 3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Apply the remaining prose and identifier edits against the current gates and counter semantics.
Finding: Recovered the original wording from Git. One helper is fixed; the GET event counts reads that return a body.
Remaining work: Recover the original replacements with `git show 77905eeca69:docs/superpowers/cas/BACKLOG.md` at the named heading. Apply the promote and freshness wording against current code and keep the corrected helper. Say one cold load and four hits in the journal fixture. Explain in troubleshooting that the immutable decode can survive an out-of-band body change and that the retained view is keyed to the resolved manifest ID.
Links: No prerequisite or unblock. Overlaps CAS-2's event-help audit and CAS-130's comment review. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-239
---
<!-- COMMENTS:END -->
