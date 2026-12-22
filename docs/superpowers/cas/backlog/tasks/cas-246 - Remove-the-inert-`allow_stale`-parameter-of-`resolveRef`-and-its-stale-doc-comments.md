---
id: CAS-246
title: Remove the unused resolveRef stale-read option
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.h
priority: low
type: chore
ordinal: 311000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Remove an unused internal parameter and its misleading comments.

**Why.** `allow_stale` is passed to `resolveRef`, but the ledger ignores it.

**Goal.** Remove the parameter and stale comments while preserving `Freshness` behavior.

**Details.**
- `CasRefLedger::resolveRef` ignores the parameter (`CA/Pool/CasRefLedger.cpp:285`, `bool /*allow_stale*/`, explained at `:289`):
- one authoritative cached `RefTableState` per mounted writer, nothing to be stale against. It is still declared
- (`CasRefLedger.h:138`, `CasPool.h:588`), forwarded (`CasPool.cpp:1973-1975`) and passed (`CA/Parts/PartFolderAccess.cpp:289,579`),
- and two comments still describe it: `PartFolderAccess.h:61` (`CachedForLoad`, "allow_stale=true") and
- `ContentAddressedTransaction.cpp:1239`. `Freshness` itself stays: `ForceFresh`/`StrictValidate` gate `getView`'s manifest proof.
- Provenance: BACKLOG/docs-and-cleanup.md#resolve-ref-allow-stale-inert-parameter (2031-triage CAS-110); verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No declaration, caller or comment mentions `allow_stale`
- [ ] #2 The `CAS*` gtest gate is green with no behavior change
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
First recorded: 2026-08-21 (2583e3427aa, by 'resolve-ref-allow-stale-inert-parameter')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit ec91bd7a3ca9; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `db73e96bed20` (source commit `9b431e996902` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -rn allow_stale over ContentAddressed/ still finds 9 hits; resolveRef at Pool/CasRefLedger.cpp:345 still has bool /*allow_stale*/. Changes: none. Pointers stale: CasRefLedger.cpp:285/:289 now :345-366.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + gates.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Remove the unused ref-resolution arguments in one mechanical change while preserving audit and view-cache behavior.
Finding: Remove the inert flag, preserve deferred audit, and keep Freshness for getView. Four direct-call gtest files pass the old flag.
Remaining work: Drop the boolean from both ledger and pool APIs and pass `ResolveAudit` directly, preserving `Emit` as the default. Remove the now-redundant `Freshness` argument from ref-only facade calls in `PartFolderAccess` and their metadata/rename/stamp callers (examples at `ContentAddressedMetadataStorage.cpp:1712–1713,1775,1863` and `PartFolderAccess.cpp:608–618,724`).
Links: No prerequisite or downstream blocker. CAS-183 shares the resolver but changes removal-latch semantics and can land independently. CAS-25 shares read callers and owns redundant path resolution.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-246
---
<!-- COMMENTS:END -->
