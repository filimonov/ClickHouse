---
id: CAS-352
title: Confirm a slot's absence with a LIST before a terminal stop
status: To Do
assignee: []
created_date: '2026-10-08 16:49'
updated_date: '2026-11-22 00:59'
labels:
  - 'area:mounts'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1w'
milestone: m-8
dependencies: []
priority: medium
type: enhancement
ordinal: 446000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
PR 6 of the lease series (absence only on a named `NoSuchKey`) was withdrawn by the owner on 2026-10-08 as too format-sensitive: an unnamed 404 or `NotFound` store would never mount, and upstream accepts both. Replacement for series PR 12: `ProvenAbsent` = the GET answered 404 (named or not) AND a LIST of the key's prefix does not contain the key; a failed or 404 LIST is `NotObserved` and does not stop the server. Applies to `slot_absent`, `pool_identity_lost` and the reacquire anchor/counter checks. Tests use the wire-level HTTP harness from the withdrawn branch `cas-lease-pr06-absence-per-verb` (proxy answering 404 to everything gives `NotObserved`; GET 404 plus LIST without the key stops).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A proxy 404 on GET and LIST never stops the server
- [ ] #2 GET 404 with the key absent from the LIST stops the server
- [ ] #3 No bucket requirement on the 404 body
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
2026-10-14: add the new absence-based decisions to the site list: claim recheck with owner absent, rejoin with epoch or mount missing, admin with absent counter.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: ProvenAbsent exists only as a write-attempt Observation (Backend/CasWriteResult.h:35, CasRequests.cpp:814,843); no GET-404-plus-LIST confirmation of slot absence found; original series PR withdrawn. Changes: none. Would settle it: read of slot_absent / pool_identity_lost decision sites to confirm they still stop on a bare GET 404.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: absence corroboration is missing, and the process-stop acceptance criteria assume lifecycle behavior that HEAD never installed.
Size: M (unchanged). Estimate: 3–4.5 d for disk scope.
Assessment: size M, estimate 3–4.5 d (bucket 1w), complexity medium, risk medium -> high, certainty high.
Recommendation: rewrite the task: Add an absence check for present-day disk lifecycle and admission decisions, and make the proposed process-wide shutdown policy an explicit dependency if it is still wanted.
Finding: Generic 404s can terminalize a disk after two GETs. Renewal stops locally; the proposed process-stop policy is absent.
Remaining work: Define a lifecycle-only corroboration result and keep ordinary reads and conditional-write reconciliation intact. For renewal, cover both initial conflict resolution and `readUntilObserved`. For sentinels and admission, enumerate the exact sites above, including the HEAD-only rejoin counter if the owner wants one GET-based contract.
Links: Coordinate the absent-owner arm with CAS-427 before making that refusal terminal, and reuse CAS-156.2's operator recovery language. Process-stop acceptance depends on the shutdown classification and callbacks envisioned by lease series PRs 12/14.
Owner questions: 1. Should a corroborated absence settle the disk's lifecycle only, or request graceful shutdown of the process as in the October spec? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-352
---
<!-- COMMENTS:END -->
