---
id: CAS-130
title: Remove internal plan tags from source comments
status: Done
assignee: []
created_date: '2026-08-22'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:upstream'
  - 'risk:low'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-4
dependencies: []
references:
  - src/Common/ProfileEvents.cpp
  - src/Common/ThreadStatus.h
  - src/Disks/tests/gtest_ca_wiring.cpp
priority: low
type: chore
ordinal: 169000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Source comments still contain internal plan and review tags.

**Why.** Readers may see a tag without its original context.

**Goal.** Remove those tags while preserving each explanation.

**Details.**

- Historically, about 239 lines in 72 files under `src`/`programs` carry `B<number>` tags, 60 files outside `CA/` (regex over-matches, treat as approximate), e.g. `src/Common/ProfileEvents.cpp:789` (B168), `src/Common/ThreadStatus.h:91` (B90).
  Eight `M-W` plan references remain in `src/Disks/tests/gtest_ca_wiring.cpp:31,332,875,1029,1468,1520,1632` and `gtest_cas_layout.cpp:126`.
  The 2026-11-22 deep study found 152 CAS comment lines in 44 files, including two `M-W` sites.
  Policy: keep the reason, drop the provenance.
  One sweep, not a fix round per site; P2 because most hits are in shared code.
- Provenance: BACKLOG/operability-and-introspection.md#internal-provenance-ships (opus review M8) and #b131-repo-hygiene-mw-sweep ([B131]); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
- Update 2026-11-21: Most B-tags were swept already: 7 files with bracketed B-tags remain on this branch (e.g. src/IO/S3Defines.h, src/IO/S3/PocoHTTPClient.h, src/IO/S3/tests/gtest_aws_s3_client.cpp) plus M-W references in gtest_ca_wiring.cpp (:31 seen).
  Re-run the sweep to size the rest.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No comment under `src`/`programs` cites a `B<number>`, `M-W` or `D-W1` tag, and each edited comment still states its reason
- [ ] #2 The sweep lands as one commit that touches only comments and builds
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
First recorded: 2026-08-22 (8b9cd77b94e, by 'internal-provenance-ships')

Split off: the 18 comment blocks in ten files (S3Defines.h, PocoHTTPClient.h/.cpp, gtest_aws_s3_client.cpp, DiskObjectStorage.h/.cpp, ContentAddressedMetadataStorage.h/.cpp, ContentAddressedTransaction.cpp, ContentAddressedGarbageCollectionLog.h) are done by the task "Remove plan tags from comments in ten shared and CAS product files". Criterion 1 applies to the rest, as one commit: other bare and bracketed tags (including rev.7, Task 5, Task 8, [C1], [C2], [C5]), the test files, the probe B1/B2 names under CA/Gc, pre-B122 in gtest_ca_wiring.cpp, and M-W references. The literal `injected publish failure (B122)` in gtest_ca_wiring.cpp is code and stays outside the sweep. The B170 tag in ContentAddressedLog.h is removed by the cas_log comment task. New task: CAS-611.

2026-12-01: the split-off task CAS-611 is archived (its commit was removed at review); the eighteen blocks it named are back in this task. Lesson for the next attempt: remove the tags only, do not rewrite the claims in the same commit.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (b881e3d9bb3a, c1eecb53981b, 2746b4139aa6). No `B<number>`, `M-W` or `D-W1` tag is left in comments under `src` and `programs`. The sweep took three commits, not one. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: on cas-blob-intents the `B<n>` tags are mostly gone: a grep of `[Bnnn]`/`(Bnnn)` forms finds 7 files in src/programs (e.g. src/IO/S3Defines.h, src/IO/S3/PocoHTTPClient.h, src/IO/S3/tests/gtest_aws_s3_client.cpp, gtest_cas_protocol_scenarios.cpp), against ~72 in the task; ProfileEvents.cpp and ThreadStatus.h no longer carry them; `M-W` still at gtest_ca_wiring.cpp:31. Changes: description: Update paragraph appended. Pointers stale: ProfileEvents.cpp:789 and ThreadStatus.h:91 no longer match; counts (239 lines, 72 files) are out of date. Would settle it: full list of remaining plan/backlog tags (the grep covered only bracketed B-forms and one M-W check).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: M -> S (label updated). Estimate: 6–8 h + CI.
Assessment: size M -> S, estimate 6–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Replace the stale inventory with the full remaining comment set and define the scope around comments before scheduling the sweep.
Finding: The full scan finds 152 CAS comment lines across 44 files, including two M-W sites. Most hits use bare tags.
Remaining work: Sweep bracketed and bare tags, including numbered probes, using descriptive names consistently where multiple sites share an invariant. Keep the exact pool identity probe in the empty-enumeration rationale (`CA/ContentAddressedMetadataStorage.cpp:1330–1359`), the own-content scope and precommit ordering in `gtest_ca_wiring.cpp:2518–2524,2580–2591`, and the HTTP threshold and caller scope.
Links: No prerequisite, unblock or same-fix task. Prior partial sweep `8d4025dd159`. A single optional stabilization commit after comment-only review.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-130
---
<!-- COMMENTS:END -->
