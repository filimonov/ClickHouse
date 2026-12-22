---
id: CAS-109
title: Correct the CAS format compatibility policy in public docs
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:medium'
  - 'area:docs'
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
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-0
dependencies: []
references:
  - docs/en/antalya/cas/index.md
  - docs/en/antalya/cas/roadmap.md
priority: medium
type: docs
ordinal: 147000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Public pages say CAS format changes need no compatibility. The accepted policy requires a compatibility path.

**Example.** `roadmap.md` says a format change needs only a version bump.

**Goal.** Make the documented format freeze and upgrade policy consistent.

**Details.**

- decision-4 froze the on-S3 format at `26.6.4.20001.altinityantalya`; later changes ship a new format version with a
compatibility path. The user docs still say the opposite: `docs/en/antalya/cas/index.md:77-80` ("Pre-release means the
format can change cheaply, with zero compatibility ..."), `docs/en/antalya/cas/roadmap.md:12` and `:88` ("the format and
settings surface can still change ... pre-release"). An operator planning a first deployment reads these pages first.

- Provenance: BACKLOG/operability-and-introspection.md#b180-format-freeze (side note); verified 2026-09-26 against dd0ed2f263a. Related decision-4.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `index.md` and `roadmap.md` state the format is frozen as of `26.6.4.20001.altinityantalya` and that later versions keep a compatibility path
- [ ] #2 No page under `docs/en/antalya/cas/` says the on-S3 format can change without compatibility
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `26.6.4.20001.altinityantalya` is 2026-09-16 (cbf3fe14e36); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 03132e5af61e; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `c96fa73a3a9e` (source commit `f9bab32115bf` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 index.md:78-79 and roadmap.md:12,92 still say format can change cheaply / zero compatibility. Changes: none. Size: XS. Pointers stale: roadmap.md second pointer is now :92 (was :88); index.md :78-79.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the two named pages contradict the freeze, and two architecture pages need the same correction.
Size: XS -> S (label updated). Estimate: 1–1.5 h across refs.
Assessment: size XS -> S, estimate 1–1.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct the compatibility policy in all four public pages in one docs commit and carry the policy correction to 26.6.
Finding: Four pages on both lines contradict the freeze. Intent HEAD already documents an offline compatibility path.
Remaining work: Make the existing Status section authoritative: CAS is experimental, the persistent format was fixed at `26.6.4.20001.altinityantalya`, and subsequent format changes require a new version and documented upgrade/compatibility path. Carry the version and policy into the roadmap introduction and replace its contradictory limitation. Link architecture overview to Status and qualify the storage-layout parsing paragraph with the same policy.
Links: Decision-4 is accepted and fully read. No prerequisite. Unblocks CAS-110. CAS-117 owns any general mixed-version rollout design. CAS-247 shares `roadmap.md` but addresses command naming and evidence paths.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-109
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Public docs misstate the format-compatibility policy.
Exposure: Readers of the CAS docs.
Fix: 1-1.5 h docs edit.
Effect on this task: The 26.6 docs port is dropped; the task continues for the current docs.
---
<!-- COMMENTS:END -->
