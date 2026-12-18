---
id: CAS-330
title: Retire the old marker handover proposal
status: Done
assignee: []
created_date: '2026-09-30 18:58'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - cas
  - gc
  - format
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
dependencies:
  - CAS-30
  - CAS-328
priority: low
ordinal: 419000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Retire a proposal to preserve a marker token across a leader change.

**Why.** The current collector uses durable deletion intents instead of the proposed pinned marker.

**Goal.** Preserve the historical compatibility constraints for reference.

**Details.** The following describes the old proposal, not current behavior:

After CAS-30 PR1 the marker delete is `DELETE .meta If-Match: M`, with M kept in leader memory between graduation (round c+1) and the delete (round c+2). A leader change or restart in between loses M and the marker is left as an orphan `.meta` over an absent body (harmless, bounded to leader changes). Persisting M in the `condemned` run row removes the orphan case.

Blocked until a release whose readers skip unknown keys in `cas_run` rows (CAS-328, PR #2455) runs on every node of every pool: readers of 26.6.4 are strict and would fail with `CORRUPTED_DATA` on the new key. Optional plain key (not `!`): an old reader that skips it just keeps the PR1 behaviour (skip the marker delete).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A leader change between graduation and delete still deletes the marker (integration test with a leader handover)
- [ ] #2 No compatibility-version bump
- [ ] #3 The `condemned` row carries the marker etag as an optional plain key; readers without it keep the PR1 skip behaviour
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
2026-11-30 review: closed, the current collector uses durable intents and removes their keys in `Gc/CasGc.cpp:1266-1275`; the proposed pinned marker path is absent.
2026-09-30: only needed under V1 (pinned delete). Owner decision keeps PR1 without pins; this task is relevant only if CAS-329 later adopts V1. Kept as Low.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:27
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: the task's own note (2026-09-30) says it matters only if CAS-329 adopts variant V1 (pinned marker delete); CAS-329 is obsolete because the condemn-marker GC chain is gone from ContentAddressed/Gc/ (no condemn hit); only format files still mention Condemned. Changes: none. Links: depends on obsolete CAS-329 chain; CAS-328 (strict readers). Would settle it: whether any live 'condemned' run-row or orphan-marker case remains in the current GC (a grep of Formats/CasRecordStreamFormat.cpp for the Condemned row would settle it).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: obsolete -> obsolete (high), unchanged.
Size: unset -> XS (label updated). Estimate: 15–30 min.
Assessment: size XS, estimate 15–30 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: The release lines already handle marker cleanup across handover, and intent HEAD uses durable incarnation-specific intent keys. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: Both releases test marker cleanup across handover without pins. Intent HEAD derives cleanup keys from the body token.
Remaining work: Close the backlog item and cross-reference the release handover fixture and generation-4 cleanup instructions. No code, format, or test work remains for this proposal. Keep the frozen format and exact-token safeguards. If a separately observed release marker leak needs work, trace the actual settlement before choosing a fix, as in CAS-497. Keep destructive intent cleanup tied to proven cuts and exact identities.
Links: CAS-30 and CAS-328 shipped their respective marker fix and reader change. CAS-329 and CAS-331 explain why the V1 dependency never materialized. CAS-497 owns a separate release marker cleanup observation.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-330
---
<!-- COMMENTS:END -->
