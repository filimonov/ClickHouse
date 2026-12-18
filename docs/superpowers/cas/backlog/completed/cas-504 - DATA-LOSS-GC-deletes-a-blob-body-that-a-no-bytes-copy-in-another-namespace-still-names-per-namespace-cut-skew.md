---
id: CAS-504
title: >-
  DATA LOSS: GC deletes a blob body that a no-bytes copy in another namespace
  still names (per-namespace cut skew)
status: Done
assignee: []
created_date: '2026-11-19 11:06'
updated_date: '2026-11-22 10:07'
labels:
  - cas
  - gc
  - data-loss
  - 'area:gc'
  - 'confidence:solid'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
  - '26.6:out-by-freeze'
dependencies: []
priority: critical
type: bug
ordinal: 609000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Reproduced at `work/antalya-26.8/cas-blob-intents` tip `1fbdd9555c4` by a deterministic gtest (patch: `tmp/intents/reports/crossns-repro.patch`, appended to `gtest_cas_gc_intents.cpp`; cases `DestinationFirst` and `SourceFirst` lose the body: `deleted` 1, fsck `dangling` 1; the control `BeforeTheRound` keeps it). Schedule: W reuses body t inside the round that condemns it (the round commits `pending(t)`); inside the NEXT round's intake a no-bytes copy of W's reference is made into another namespace and W's part is dropped; the fold reads the destination namespace before the copy and the source after the drop: zero, G4 deletes t. Cause: the cut is per namespace: each is proven when its own next key reads absent (`CA/Gc/CasGc.cpp:2967-2987`); pass 1 reads each namespace once in name order; nothing re-probes before destructive decisions. Operations that copy and drop by themselves: `MOVE PARTITION TO TABLE`, `RENAME TABLE` across namespaces (`republishRef`); with a following synchronous drop: `ATTACH PARTITION FROM`, `REPLACE PARTITION`, replica fetch by relink. Window (estimated): 10-50 ms on a small pool, 1-2 s across 1000 namespaces, up to 60 s for a busy source namespace. Lost: one column file of a part, for every replica. Versions: the intent protocol deletes after two zero cuts and is exposed to a ONE-hop schedule; the marker protocol (base `0aa837e942e`, released 26.6) needs three zero cuts: the one-hop schedule is spared there, a two-hop relay would be needed (reasoning, not run). Fix options: (1) a second collect of positive edges after the intake (GC-only, no format change; one GET per namespace per round with destructive work); (2) no-bytes copies read the intent (2 requests per blob on relink / hardlink paths); (3) a hand-over record in the source log (format change); (4) restore the three-cut spacing (mitigation only). Report: `tmp/intents/reports/crossns-loss.md`. PR 2917 must not merge without a fix.
<!-- SECTION:DESCRIPTION:END -->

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
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: repro tests are committed (4e478a0ce9f, 2389c55c9f5; gtest_cas_gc_intents.cpp, gtest_cas_gc_round_interleave.cpp); no GC commit found that re-probes or collects positive edges before destructive decisions. Changes: area set to gc; size unset -> large (L): fix option 1 needs a second collect with tests and a model check; options 3 changes the format; risk set to high; confidence set to solid; impact:data-loss; type unset -> bug; priority high -> critical: reproduced data loss (a column file of a part, for every replica) through MOVE PARTITION TO TABLE and RENAME TABLE across namespaces: normal operations, narrow window. Size: L. Links: PR 2917 must not merge without a fix; CAS-505 (coverage gap that hid it). Would settle it: Run DestinationFirst / SourceFirst on the branch tip to see whether they still lose the body, and check whether a fix is staged in the spec/plan work on this topic.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> done (high), CHANGED: the touched-zero veto is implemented and tested in the intent branch and present in the locally recorded PR 2917 series.
Size: L -> XS (label updated). Estimate: 0.5 h.
Assessment: size L -> XS, estimate 0.5 h (bucket 1h), complexity low, risk high -> low, certainty high.
Recommendation: close as done: Record the fix on the intent line and track the marker-protocol relay as a separate 26.6 investigation. (status set to Done)
Finding: Intent GC carries touched zeroes. Both walk orders and relay cases are covered. The 26.6 relay is unverified.
Remaining work: No remaining implementation for the reproduced intent-path defect. Retain the D1, relay, sharded and quiet-reclamation gates as PR 2917 moves through CI. For a release-line follow-up, adapt the two-hop test to the 26.6 checkpoint and marker conditions, verify that each hop executes and both zero decisions are attempted, and assert that the final destination's body remains and fsck is clean.
Links: PR 2917 carries the fix. CAS-505 owns the broader interleave coverage and model work. CAS-506 owns replacing an old undercounted baseline in a stopped pool. CAS-508 is deferred provenance hardening, separate from the shipped copy-source confirmation.
Owner questions: 1. Should the modeled 26.6 relay be tested and triaged for a release-line fix, or recorded as an unverified legacy exposure pending retirement of the marker path?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-504
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: None established.
Consequences: On 26.8 the bug deleted a blob body that a no-bytes copy in another namespace still named (data loss); fixed there by PR 2917.
Exposure: Not established on 26.6: its marker protocol uses a different per-life checkpoint ceiling, and no 26.6 repro exists.
Fix: No 26.6 fix exists; a marker-specific change would be new design after a 1-2 day reproduction.
Effect on this task: Nothing is ported to 26.6; the 26.6 reproduction is an investigation, not a port, and any fix it finds is judged again against these criteria.
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: Record the fix on the intent line and track the marker-protocol relay as a separate 26.6 investigation. Intent GC carries touched zeroes. Both walk orders and relay cases are covered. The 26.6 relay is unverified.
<!-- SECTION:FINAL_SUMMARY:END -->
