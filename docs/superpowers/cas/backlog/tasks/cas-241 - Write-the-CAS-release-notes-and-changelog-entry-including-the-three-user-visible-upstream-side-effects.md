---
id: CAS-241
title: Publish CAS release and upgrade notes
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-30 21:45'
labels:
  - 'user-impact:medium'
  - 'area:docs'
  - 'area:upstream'
  - 'complexity:small'
  - 'risk:low'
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
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-0
dependencies: []
references:
  - programs/server/config.xml
  - docs/superpowers/cas/fable-review-triage.md
  - CHANGELOG.md
priority: medium
type: docs
ordinal: 306000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators may miss behavior changes when adopting or upgrading CAS.

**Example.** CAS disk commands now return a failure status in batch mode, which scripts may need to handle.

**Goal.** Publish verified, version-specific CAS feature and upgrade notes through the release process.

**Details.**

- No changelog line exists for CAS: `CHANGELOG.md` and `docs/changelogs/` have zero hits for content-addressed or antalya. `CHANGELOG.md`
is assembled from PR "Changelog entry" fields, so the fix is a "New Feature" entry in the CAS PR description plus the Antalya
release notes, not a hand edit. Behavior changes an upgrading user can hit and must be told about:
- The earlier claim that `clickhouse-disks --query` exits with the failing command's code is too broad: in 26.8 CAS command failures latch exit status 1 (carve-out is CAS-61; no changelog line yet).
- the `lazy_load_tables` `SYSTEM`-command behavior change (written up nowhere).
- `cas_log` and `cas_gc_log` ship enabled by default (`programs/server/config.xml:1201,1321`).
- unknown CAS config keys are now rejected (`73f49694b37`).
- on `gcs_hmac`, every request is GOOG4-signed and `x-amz-*` headers are handled strictly (`fable-review-triage.md` M-item, point 2).

- Provenance: BACKLOG/docs-and-cleanup.md#cas-changelog-entry-missing (from final-checks-todo.md item 12b) and [CHANGELOG-unknown-config-key-rejection]. Verified 2026-09-26 against 6eb16e1cc56.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The authoritative CAS feature release record has a 'New Feature' changelog entry
- [ ] #2 The Antalya release notes list all five behavior changes above, each with the setting or command it concerns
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
First recorded: 2026-08-04 (0f266066bef, by 'CHANGELOG-unknown-config-key-rejection')

2026-12-01, stabilization: not taken as a small fix. Needs the owner's decision on which release record is authoritative. Evidence: tmp/stab/batch-01/DOSSIER-D.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 CHANGELOG.md has 0 hits for content-addressed/antalya; cas_log config exists at programs/server/config.xml:1229. Changes: none. Pointers stale: config.xml cas_log now at :1229 (task says :1201). Would settle it: whether the CAS PR description has a changelog entry and Antalya release notes exist outside the repo.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: scope the announcement to actual releases and replace the obsolete blanket CLI exit-code claim.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Identify the original feature announcement and the target upgrade, then publish the five verified behaviors with version-specific wording through Antalya's release process.
Finding: 26.8 latches exit 1 for CAS commands only. The local intent PR draft covers migration, not the original feature announcement.
Remaining work: Establish the release interval and the original CAS PR's entry, then put the opt-in announcement in the designated PR/release record using the template. Keep the existing generation-4 compatibility notice for the intent change and link the applicable migration guidance from the upgrade notes (`docs/en/antalya/cas/configuration.md:367–375` is intent-specific).
Links: CAS-59/60/61 own the exit-code follow-ups, CAS-230 the lazy MV gap, and CAS-232.1 the upstream GCS carve-out. CAS-117 overlaps the upgrade guidance. Those tasks need not land before documenting shipped behavior. This belongs in release preparation.
Owner questions: 1. Which release record is authoritative for the feature announcement, and should the upgrade note cover first adoption, 26.6 to stock 26.8, or 26.6 to a 26.8 build with intents?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-241
---
<!-- COMMENTS:END -->
