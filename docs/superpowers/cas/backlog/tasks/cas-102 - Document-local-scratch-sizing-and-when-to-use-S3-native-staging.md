---
id: CAS-102
title: Explain how much local scratch space CAS needs
status: Done
assignee: []
created_date: '2026-07-06'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:medium'
  - 'area:docs'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-7
dependencies: []
references:
  - docs/en/antalya/cas/configuration.md
  - docs/en/antalya/cas/architecture/part-lifecycle.md
documentation:
  - docs/superpowers/cas/2026-08-31-scenario-repair-ledger.md
priority: medium
type: docs
ordinal: 140000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS writes can fill local scratch space, but the configuration guide does not size it.

**Example.** A 100 GiB workload was predicted to need 93 GiB; 108.4 GB was observed.

**Goal.** Operators can budget scratch and choose S3 staging when appropriate.

**Details.**

- With the default `cas_staging_backend = local` (`R/ContentAddressedSettings.cpp:86`) every blob-class file spills whole to local scratch before upload, because its key needs the content hash. A 100 GiB merge was predicted to spill 93 GiB (108.4 GB observed); a part file larger than free scratch cannot be written.
S3-native staging reduces this but stays opt-in (user decision) and needs native same-store copy at mount. Oversized inline candidates can still spill locally. Budget the peak sum, including finalized files awaiting commit or abort. Sum budgets when disks share a filesystem, and leave room for other consumers and leftovers.
Operator docs name the scratch path (`docs/en/antalya/cas/configuration.md:93`) but not the free-space requirement or the trade-off.

- Provenance: BACKLOG/performance.md#scale-findings [scratch=full-part] (+ orphaned 2026-08-04 triage confirmation). Verified 2026-09-26 against `dd0ed2f263a`. The measurement is from S01/S02 in `docs/superpowers/cas/2026-08-31-scenario-repair-ledger.md:68`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `docs/en/antalya/cas/configuration.md` states that scratch needs free space for the peak sum of staged files held concurrently, including finalized files awaiting commit or abort, per disk
- [ ] #2 The docs say when to switch to `cas_staging_backend = s3` and what it requires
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
First recorded: 2026-07-06 (4abf5b743ed, by 'scratch=full-part')

2031-triage CAS-046: the scratch = full part bytes half (`[scratch=full-part]`); guard and sweep half is CAS-125.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit af3f6e3393a2; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `30942cafcf22` (source commit `ed88fc77c072` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 configuration.md:114 documents cas_staging_backend but no scratch free-space requirement or when-to-switch guidance. Changes: none. Pointers stale: setting is now named cas_staging_backend in docs (task says staging_backend); configuration.md:93 moved. Would settle it: full read of configuration.md and part-lifecycle.md for scratch sizing text (one grep only).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 3–4 h + docs CI.
Assessment: size XS -> S, estimate 3–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add the per-filesystem scratch budget and the criteria for opting into S3-native staging to the CAS configuration guide.
Finding: Local scratch holds concurrent payloads through transaction cleanup. S3-native staging still spills oversized inline candidates.
Remaining work: Add an explicitly anchored subsection in `configuration.md`. State that each CAS disk needs enough free scratch for its largest staged file and that the operational budget is the peak sum of all payloads staged concurrently, including finalized files awaiting commit or abort. Sum concurrent disk budgets when paths share a filesystem and leave room for other local consumers and leftover files.
Links: No prerequisite. CAS-125 tracks early free-space refusal and local orphan cleanup. CAS-101 covers idle scratch attribution. CAS-80 covers inline placement. This is a standalone stabilization PR candidate.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-102
---
<!-- COMMENTS:END -->
