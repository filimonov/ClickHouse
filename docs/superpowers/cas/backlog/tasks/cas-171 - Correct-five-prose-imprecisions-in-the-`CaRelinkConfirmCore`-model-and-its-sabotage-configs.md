---
id: CAS-171
title: Clarify the relink model and sabotage comments
status: Done
assignee: []
created_date: '2026-09-02'
updated_date: '2026-12-23 00:50'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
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
  - 'stab-20261201:skipped'
dependencies: []
references:
  - docs/superpowers/models/CaRelinkConfirmCore.tla
  - docs/superpowers/models/CaRelinkConfirmCore_sab_touchblind.cfg
  - docs/superpowers/models/CaRelinkConfirmCore_sab_stalecache.cfg
  - docs/superpowers/models/CaRelinkConfirmCore_sab_nopoison.cfg
documentation:
  - docs/superpowers/models/CaRelinkConfirmCore_RESULTS.md
priority: low
type: docs
ordinal: 221000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Correct misleading explanations in the relink model and its sabotage configurations.

**Why.** The comments can lead maintainers to misunderstand the modeled safety rules.

**Goal.** Keep the model behavior and recorded TLC verdicts unchanged while fixing the prose.

**Details.**

- Found 2026-09-02, all still present at HEAD (`docs/superpowers/models/`):
`CaRelinkConfirmCore_sab_touchblind.cfg` header says "With only two admitted shapes", but rule 3 cannot refuse under `SabotageTouchBlind` because the predicate is constant-false regardless of shape count.
`SenderAdmitNoop`'s `~NoopDurable` guard has no comment naming the defect it prevents.
`CaRelinkConfirmCore_sab_stalecache.cfg` header's "lane quiescence" no longer matches rule 3.
The module header's "Each Sabotage* flag removes exactly ONE load-bearing rule" invites a false partition reading; the tenure comment's "same guard as NsNoise" is analogous, not identical; the `_sab_nopoison` narrative is loose about where graduation completes.
None blocking; comments only, no spec change.

- Provenance: BACKLOG/gcs.md#relink-confirm-lane-livelock [relink-confirm-model-prose] (moved from BACKLOG.md). Verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Each of the five texts is corrected, cited by operator or config name
- [x] #2 TLC re-runs of `main` and every `_sab_*` config give the same verdicts as `CaRelinkConfirmCore_RESULTS.md`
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
First recorded: 2026-09-02 (12e81e7871c, by 'relink-confirm-model-prose')

2026-12-01, stabilization: not taken as a small fix. The files are under docs/superpowers, not on the code branch. Evidence: tmp/stab/batch-01/DOSSIER-E.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: docs/superpowers/models/CaRelinkConfirmCore_sab_touchblind.cfg still contains "With only two admitted shapes". Changes: none. Would settle it: other four texts not individually checked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.25–2 h.
Assessment: size XS -> S, estimate 1.25–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Fix the inherited model explanations in one comments-only commit and compare the named TLC outcomes against the recorded battery.
Finding: All five prose findings remain. Removing the noop admission guard would let an old durable record close a new tenure.
Remaining work: Edit comments in the TLA module and the named configs, and align the two Results passages about touch-blind and no-poison. Apply the shared predicate and admission explanations in the inherited header and operators of `CaRelinkConfirmCoreIntent.tla:54–66,263–293` if touching the companion copy. Preserve its own two-round `GSettle` at :598–610 and keep the original historical holey-LIST witness. Review the diff for comments-only changes.
Links: No formal dependency. CAS-170 uses this model's bounded evidence. CAS-365 added the three later slot sabotages to the same battery. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-171
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, The five texts are corrected. `run_relinkconfirm.sh` met every expectation: `main` with 278,915 states, and all sabotage configs give the recorded verdicts.
<!-- SECTION:FINAL_SUMMARY:END -->
