---
id: CAS-475
title: Test mixed-version pools with different lease lengths
status: To Do
assignee: []
created_date: '2026-11-13 03:02'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:lease'
  - 'origin:review'
  - 'area:testing'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: low
type: task
ordinal: 580000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Test an old GC leader and a newer mount with different lease lengths.

**Why.** An old leader can fence a longer lease before the newer holder expects.

**Goal.** Record the observed fence and safe recovery in the upgrade notes.

**Details.**
- Builds before v26.6.8.20003 (and antalya-26.8 builds before PR 2805) wait only their own lease and can fence a holder with a 120 s lease after about 40 s of stalled renewals.
  By reading the code the holder fails closed and remounts with a new epoch.
  The historical 120 s exposure needs a separate stand case.
  At the current 40 s default, a 60 s pause exhausts the holder before its renewal can conflict; adjust the experiment.
  The original proposal was: old build as GC leader, new build as holder, SIGSTOP the holder for 60 s, SIGCONT with an insert in flight; expect a token conflict on renewal, a local fence, a remount, and no write accepted after the fence.
  Record the result in the upgrade notes of docs/en/antalya/cas/configuration.md.
  Source: whole-branch review of wave 1 of PR https://github.com/Altinity/ClickHouse/pull/2831, tmp/prbundle/wave1/final/umbrella-aggregate.md (V-01, U-02).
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
2026-11-17: The default mount lease is 40 s since PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) commit feb86da1f4a (30 s -> 120 s -> 40 s). Earlier notes that name 120 s no longer describe the default. At 40 s a restart after a kill waits about 47 s and the write window in a store outage is 14 s. The mixed-lease case to test is 30 s with 40 s.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No stand case: no `SIGSTOP`/mixed-lease test in `tests/integration/test_cas_*`; `docs/en/antalya/cas/configuration.md:128-140` documents the exposure and the pin from code reading only. Left: A mixed-binary stand run; note the 26.6 -> 26.8 path forbids mixed versions (`configuration.md:587`), so only pre-rule 26.8 builds are exposed. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 docs/en/antalya/cas/configuration.md:325-345 documents the mixed-pool exposure and the pin to 30000 from code reading; no stand result (SIGSTOP scenario) in docs or tests/integration/test_cas_* (grep SIGSTOP empty). Changes: type unset -> task: a stand run. Pointers stale: the description's 120 s lease (the default is 40 s, per the title and configuration.md). Would settle it: a stand run record of the old-build-leader plus new-build-holder scenario.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the inherited 60 s pause misses the 40 s holder's admission window and can prevent the renewal from reaching the store. Intent HEAD also requires a different pool generation.
Size: unset -> M (label updated). Estimate: 1–2 d + 2–3 h.
Assessment: size M, estimate 1–2 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Separate the supported legacy rolling-upgrade check from the early-fence stress case and name the compatible binaries for each.
Finding: A 60 s pause exhausts a 40 s holder before renewal can conflict. Intent HEAD requires a different pool generation.
Remaining work: Add a standalone mixed-binary stand case, with separate roots and a fresh isolated pool. Pin leader identity and keep its observation map across rounds. Record the watched token, external fence write, the holder's actual send/renewal outcome, local pause and new epoch.
Links: CAS-480 explains the move to 40 s. CAS-405.3 overlaps default lease qualification but has no pre-rule leader requirement. CAS-482 concerns same-root restart authority. Docs can land as one stabilization commit after the stand.
Owner questions: 1. Should the release gate cover the 30/40 upgrade plus pin controls, or also require the explicit 120 s legacy exposure experiment?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-475
---
<!-- COMMENTS:END -->
