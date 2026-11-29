---
id: CAS-384
title: "Avoid repeat uploads after a lost reply"
status: Done
assignee: []
created_date: '2026-10-12 15:28'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'confidence:plausible'
  - 'risk:low'
  - 'needs:measurement'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
milestone: m-8
dependencies:
  - CAS-360
priority: low
type: enhancement
ordinal: 478000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A lost upload reply once caused an unnecessary repeat upload.

**Example.** A body landed, but its freshness marker was absent.

**Goal.** Avoid uploading the same body again when reuse is safe.

**Details.**
- The old marker protocol republished every present body with an absent marker after CAS-360 (fix C).
- A proposed refinement was a range GET of the first `blob_header_len` bytes. It would adopt the body only when `incarnation_tag` was minted by this `ensureBlobPresent` call.
- The writer's own precommit edge protected its fresh publication. Foreign or old incarnations still needed republication.
- The value was low: otel.demo recorded 8 absent-marker cases in 17 days (`CASMetaAdoptBackfill`). The proposal required measurement before implementation.
- Design: `docs/superpowers/specs/2026-10-12-cas-late-request-fixes-design.md#supersedes`.
- **Current review:** The marker premise is gone. `Pool/CasPartWriteTxn.cpp:399-465` adopts a present body with no deletion intent.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-11-30 review: closed, the current intent protocol adopts a present body without a deletion intent (`Pool/CasPartWriteTxn.cpp:399-465`); the freshness-marker premise no longer exists.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: ensureBlobPresent still mints a fresh incarnation_tag per publication (Pool/CasPartWriteTxn.cpp:361) and republishes on an absent marker; the refinement is optional per its own text (8 absent-marker cases in 17 days). decision-1 does not forbid it: the HEAD stays, only an extra header read replaces a re-upload. Changes: none. Would settle it: a measurement that the absent-marker republication rate (CASMetaAdoptBackfill) matters on a current stand; task text says do it only then.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> obsolete (high), CHANGED: intent HEAD already avoids the extra upload and has no foreground freshness marker.
Size: S -> XS (label updated). Estimate: 0.5 h.
Assessment: size S -> XS, estimate 0.5 h (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: Close the intent-line task and defer a separate legacy-line optimization until a supported release shows material avoidable upload cost. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: Intent HEAD adopts a landed ambiguous upload after three reads. Both marker-based release refs retain the second publication.
Remaining work: No intent-line change. If legacy data justify opening a separate task, measure per-mode attempts and bytes actually retransmitted after a landed ambiguity. In legacy `ensureBlobPresent`, scope attempted-envelope evidence to one call.
Links: CAS-360 is the shipped marker-line fix. CAS-334 and CAS-345 cover legacy marker reconciliation. No blocker or stabilization code for intent HEAD.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-384
---
<!-- COMMENTS:END -->
