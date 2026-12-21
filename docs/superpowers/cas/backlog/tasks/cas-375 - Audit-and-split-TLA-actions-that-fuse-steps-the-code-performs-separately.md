---
id: CAS-375
title: Audit model actions for steps that can interleave
status: To Do
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:testing'
  - 'confidence:solid'
  - 'risk:medium'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'estimate:more'
milestone: m-8
dependencies: []
references:
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/SUMMARY-w1.md
  - docs/superpowers/models
priority: medium
type: task
ordinal: 469000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Audit CAS models for actions that combine separate storage requests.

**Why.** Two data-loss defects survived model checking with fused actions.

**Goal.** Split unsound actions or document why each fusion is sound.

**Details.**

- Wave 2 is complete. The implementation notes record completed splits and remaining models.

Historical task details follow. Later evidence above corrects any stale claims.

Two data-loss defects survived model checking because one action fused separate code steps (`CaGcCondemnMarkerGate:WAdopt` fuses `HEAD` and marker `GET`; `CaMountObserveCore:Write` fuses admission and store landing). A codex audit of model atomicity vs code found 11 such issues in 14 models (wave 1: docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/SUMMARY-w1.md; wave 2 was then pending for the remaining 21 models).

Wave 1 fixes to the models, failing-first: split `WAdopt`/`ObserveMeta`/`Adopt` into body read and marker read; orphan sweep deciding from an earlier snapshot and a writer staging before namespace creation (`CaGcRootLocalPartManifestCore`); `SdkResend` in blob models; split `Write` into `WriteAdmit`/`WriteLand` with `MaxFlight`; response vs landing states in `CaMountRenewRetryCore`; let `CaRefDeltaIntakeCore` allow a losing round's delete to land; deletable seals and epochs in `CaRefTableSnapshotLogCore`; catalog value and late apply in `CaRefCatalogCore`; slot holder separate from fence in `CaRelinkConfirmCore`. Review rule to add: every action that reads or writes store state must list the code requests it stands for.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 every UNSOUND fusion from both waves has a model split or a written soundness argument
- [ ] #2 review checklist for models gains the atomicity rule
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
Wave 2 done: docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/SUMMARY-w2.md. Model-fidelity items to add: `CaGcDestructiveGateCore` gates condemnation while code gates only graduation/deletion (and default/empty-proof differ); gc models erase abort/timeout intermediate states (a pre-CAS delete or artifact landed, round lost); `CaDiskLifecycle` fuses log durability with acknowledgment; `CaRelinkLaneComposition` restricts the deletion actor more than code; heartbeat create landing after timeout defeats the historical `GcLiveGate` proof; `CaGcRoundDeferCore` uses an atomic guard the code lacks. Code findings filed as separate tasks.

2026-10-12 progress: split and re-checked during the CAS-360/361/36 work — CaGcCondemnMarkerGate (WAdopt → WHead/WMetaRead/WBackfill; deferred and bounded marker delete; token recurrence; OldWriter; DeposedCut) 06e331ada7c, b483e4ea41c; CaBlobPublishCore (SdkResend, ObserveMeta split) 0acdf9c7939; CaGcRootLocalPartManifestCore (sweep split into 6 steps, admitted/unresolved requests, GFence, WRemount, blob edges, PR #2528 recheck shape) a385db56107, eae836fd008, d864fe01b7c. New models carry an 'Atomicity' table (action → code → one request) starting with CaEpochAllocCore (CAS-362/363). Not yet touched: CaMountObserveCore, CaMountRenewRetryCore, CaRefLaneCore, CaRefTableSnapshotLogCore, CaRefCatalogCore, CaRefDeltaIntakeCore, CaRelinkConfirmCore, CaDiskLifecycle and the wave-2 GC models; mount-plane models describe the unmerged lease series and must be checked against the release line separately.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: Models are on the master branch: `docs/superpowers/models/`; only `CaRefTableSnapshotLogCore.tla` carries an "Atomicity" table; `docs/superpowers/models/README.md` has no atomicity rule. Task notes list nine models not yet touched. Left: AC1 for the untouched models; AC2 checklist rule. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task notes record wave 1 and part of wave 2 split (CaGcCondemnMarkerGate, CaBlobPublishCore, CaGcRootLocalPartManifestCore, CaEpochAllocCore); SUMMARY-w2 items (CaGcDestructiveGateCore, CaDiskLifecycle, CaRelinkLaneComposition, CaGcRoundDeferCore) are listed as to-add; no 'atomicity' rule found in docs/superpowers/models README (AC #2). Changes: none. Would settle it: per-model status of the wave-2 UNSOUND items (which are already split or argued).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L -> XL (label updated). Estimate: 10–15 d total.
Assessment: size L -> XL, estimate 10–15 d (bucket more), complexity high, risk medium, certainty high.
Recommendation: rewrite the task: Use the two audits as a disposition matrix and split delivery into active intent GC, mount and ref settlement, and legacy model coverage.
Finding: GC gate, DEFER and settling models still exclude code interleavings. New intent models cover complementary halves.
Remaining work: Give each audited action an owning model, tested code ref, contract and disposition. Retain small focused proofs with explicit exclusions, and replace outdated GC properties with active intent cuts plus later admission and landing under deposition. Carry request identity/token, saved response and read snapshots, local task exit, and store effects separately where they can interleave.
Links: Reuse delivered split evidence from CAS-360, CAS-361, CAS-362 and CAS-363, plus CAS-36's sweep controls. Coordinate active intent model work with CAS-505.
Owner questions: 1. For superseded marker and erasure modules, should historical scope plus explicit counterexamples satisfy the audit, or should each old runner retain a full refined model for the release line where it applied?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-375
---
<!-- COMMENTS:END -->
