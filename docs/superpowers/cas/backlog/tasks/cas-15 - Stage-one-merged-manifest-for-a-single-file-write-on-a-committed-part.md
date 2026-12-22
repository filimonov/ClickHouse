---
id: CAS-15
title: Avoid building two manifests for a single-file change
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:13'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'complexity:medium'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:unclear'
  - 'groom-20261121:certainty-low'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
  - '26.6:out-by-freeze'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedTransaction.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Parts/PartFolderAccess.h
  - docs/superpowers/cas/2031-triage.md#cas-056
priority: medium
type: enhancement
ordinal: 21000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Changing a file in a committed part can create two manifests and extra ledger work.

**Example.** One changed file can cost two manifest PUTs, about four ledger appends, and one garbage collection deletion.

**Goal.** Build and protect one merged manifest while preserving safe publication.

**Details.**
- A single-file write/unlink on a committed part stages and precommits a scratch manifest for the EDGE-BEFORE-OBSERVE closure, then republishes a second, merged manifest and abandons the scratch build (`R/ContentAddressedTransaction.cpp:390-398`, abandon at `:436`).
  Cost per changed file: 2 manifest PUTs, ~4 ledger appends, one GC deletion;
  a mutation multiplies this by the part count.
  Repoint also emits one `cas_log` row per carried-forward leaf.
  Fix: stage the merged manifest once through the existing two-phase `PartFolderAccess::prepareEntries` + `promote` handle (`R/Parts/PartFolderAccess.h:275`).
  Distinct from the higher-volume `delete_tmp_*` repoint (gc.md `[PART-REMOVAL-REPOINT]`, audit F2).
  Protocol-adjacent: needs an explicit owner go-ahead (AGENTS.md invariant 5).
- Provenance: BACKLOG/performance.md#standalone-write-scratch-manifest-cost (2031-triage CAS-056).
  Compounds gc.md#ca-log-tables-restart-cost via audit-row volume.
  Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
- The source line numbers above are historical;
  see the current code cited in the review report.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Owner go-ahead recorded before implementation
- [ ] #2 A single-file write on a committed part issues exactly one manifest PUT and no scratch precommit, asserted by a gtest on request counts
- [ ] #3 EDGE-BEFORE-OBSERVE still holds: a GC round between staging and promote never condemns a leaf of the new manifest (test)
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
Merged from ref-protocol.md #cas-txn-commit-inside-noexcept-aftercommit option 3 (single inline entry without a scratch build): the same change, staging one merged manifest for a single-file write, also removes the scratch build and cuts the six throw points inside the noexcept commit callbacks to two; it is therefore part of the noexcept-abort mitigation, not only a write-path optimisation.

First recorded: 2026-08-21 (6e464e597ed, by 'standalone-write-scratch-manifest-cost')

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: unclear (low). Evidence: ContentAddressedTransaction.cpp no longer matches the task's description at the cited places: comments at :390 and :542 say single-file writes republish once via the repoint path; abandon at :154 concerns uncommitted transactions. Changes: none. Pointers stale: ContentAddressedTransaction.cpp:390-398 and :436 no longer describe the scratch/merged-manifest sequence. Would settle it: read the current single-file write/unlink path in ContentAddressedTransaction.cpp (formerly :390-436) to see whether a scratch manifest is still staged and abandoned.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: unclear -> valid (high), CHANGED: the current committed-ref branch still stages a delta-only scratch manifest before the merged repoint.
Size: M (unchanged). Estimate: 3–4 days.
Assessment: size M, estimate 3–4 days (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Approve a single merged build for an effective rewrite, with one durable precommit and one exact-base promoting append.
Finding: Effective writes still stage two manifests. A merged build needs exact-base and source proofs before promotion.
Remaining work: In `publishStaging`, form a canonical merged candidate from the validated base before any manifest PUT. Reuse the existing canonical equality rule and keep exact current-ref validation for no-op results. Protect carried leaves while the expected base is still live through the merged precommit. Check exact pinned continuity after the edge is durable before treating carried leaves as trusted, or give the precommit append an exact base guard.
Links: Owner protocol approval first. CAS-177 overlaps on the post-repoint scratch-abandon window and still owns its separate callback retry and release-line mitigation. Coordinate CAS-176.4 on outcome/cache hooks and CAS-379 on append admission.
Owner questions: 1. Approve the same-build merged precommit and exact-base promotion on the intent line, or keep the existing protocol and ship only the narrow CAS-177 cleanup? 2. If approved, target the intent line first or also require a separate 26.6 port?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-15
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, understood and safe fix).
Workaround: None needed.
Consequences: An extra manifest and append per single-file write on a committed part (cost).
Exposure: Single-file writes on committed parts.
Fix: A protocol change awaiting owner approval, 3-4 days.
Effect on this task: A separate 26.6 port is ruled out; the decision remains for 26.8.
---
<!-- COMMENTS:END -->
