---
id: CAS-427
title: Make the remaining permanent self-remount refusals terminal
status: To Do
assignee: []
created_date: '2026-11-04 00:09'
updated_date: '2026-11-22 01:01'
labels:
  - 'area:mounts'
  - 'complexity:small'
  - 'origin:review'
  - 'confidence:solid'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:1d'
dependencies: []
priority: low
type: bug
ordinal: 530000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A self-remount ends in IdentityLost for a foreign, retired or rewritten owner (PR B https://github.com/Altinity/ClickHouse/pull/2567, bffad2662df). Two refusals that no retry can change still back off and retry every 30 s with lifecycle not_live and no CASIdentityLost: an absent owner over a non-empty subtree (claimOwnerOrThrow 'identity lost over existing data') and a mount slot held by another server_uuid (claimMountAwaitingExpiry returns ForeignOwner). Found by the umbrella review of the #2567 remount fix (master/tmp/pr2567/review, arch and ops reports).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 an absent owner over data and a foreign slot holder end the remount in IdentityLost
- [ ] #2 a test per refusal checks lifecycle and CASIdentityLost
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasPool.cpp:1685-1692 a ForeignOwner claim in self-remount logs 'will retry' and returns false (not IdentityLost). Changes: confidence set to solid; impact:availability. Pointers stale: absent-owner-over-data branch (claimOwnerOrThrow) not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + gates.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity low, risk low -> medium, certainty high.
Recommendation: stabilization PR: Route the two proven identity refusals through the existing terminal transition with deterministic coverage.
Finding: Missing owner over data and a held foreign slot still retry. The existing foreign-owner test covers the anchor only.
Remaining work: Surface a typed owner-claim refusal for the positive missing-owner-over-data proof, preserving the startup error code/message and passing a precise remount reason. Dispatch the mount result explicitly and make `ForeignOwner` terminal after the existing permitted-reclaim check. Keep live twins, unresolved write races, ambiguous catalog reads and transient backend failures retryable.
Links: CAS-3 owns terminal signal severity and operator guidance. CAS-150 owns remount timeline observability. No prerequisite. Keep any wider post-claim recheck classification separately testable.
Owner questions: 1. Should this PR classify proven post-claim owner mismatch as terminal too, or leave that race for a follow-up that pins the existing exact-slot self-fence?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-427
---
<!-- COMMENTS:END -->
