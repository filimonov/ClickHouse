---
id: CAS-377
title: Check whether source blobs stay protected during relink or move
status: Done
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:none'
  - 'area:replication'
  - 'area:gc'
  - 'complexity:small'
  - 'confidence:speculative'
  - 'risk:high'
  - 'needs:repro'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w1-blob.md
priority: medium
type: research
ordinal: 471000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Check whether a source manifest snapshot remains protected until destination precommit.

**Why.** If another actor drops the source first, garbage collection might delete blobs still named by that snapshot.

**Goal.** Prove the ordering or file a task for a reachable gap.

**Details.**
- Codex inferred this interleaving: source resolve and the manifest snapshot precede the destination precommit. Another actor drops the source, and GC deletes its blobs.
- Promotion trusts the retained decoded entries. These are in memory, not durable ownership. Caller-level exclusion would need proving.
- Source: `docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w1-blob.md`, finding 3. CAS-484 describes a related stale-manifest race under unsafe remount.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 verdict with the interleaving or the excluding happens-before; task filed if reachable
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
2026-12-23, checked at 65159a3eefb0. Not reachable on 26.8: after the destination precommit is durable, the copy confirms that the source ref still names the same manifest, and is refused otherwise (`republishRef`, `confirmCopySources`, the relink confirm). 26.6 lacks the check for local copies and was excluded by the 2026-11-22 freeze.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text only; AC1 verdict (interleaving or excluding happens-before) not recorded. Changes: none. Would settle it: the verdict on whether a source drop plus GC can precede the destination precommit.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: intent HEAD excludes the stale-snapshot promotion on the named paths, while the two checked release refs still lack the local-copy confirmation.
Size: S (unchanged). Estimate: 2.5–4.5 h release verdict.
Assessment: size S, estimate 2.5–4.5 h (bucket 1d), complexity medium, risk high, certainty high.
Recommendation: rewrite the task: Record the answered intent-branch verdict and scope any remaining investigation to release-line local copies.
Finding: Intent HEAD confirms exact source after precommit. Both release refs still lack that guard for local republication.
Remaining work: AC1 has a current implementation verdict. Both release refs still have interserver T2 confirmation (`DataPartsExchange.cpp:1564` on 26.6, :1607 on the 26.8 base), but local republication still decodes then calls `publishEntries` without that gate (`CA/Parts/PartFolderAccess.cpp:477–504` on 26.6, :482–535 on the 26.8 base). The hardlink confirmation helper is also absent on both release refs.
Links: CAS-504 owns skewed folds after overlapping ownership. CAS-170 covers relink-confirm liveness. Preserve this ordering in CAS-273. The HEAD closure alone is a backlog edit; a release port needs its own scope.
Owner questions: 1. Which release refs still need a separate local-copy audit and fix: 26.6, 26.8 base, both, or neither?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-377
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: None.
Consequences: A local no-bytes copy can publish a part whose file GC already reclaimed (unreadable part).
Exposure: Needs a local copy racing a source drop and a GC reclaim of the same body.
Fix: No 26.6 fix is scoped; the study asks for a caller audit first.
Effect on this task: The 26.6 half is dropped; the release-line audit continues for the 26.8 base only.
---
<!-- COMMENTS:END -->
