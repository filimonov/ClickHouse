---
id: CAS-334
title: Prevent late publisher writes from clearing legacy GC markers
status: Done
assignee: []
created_date: '2026-09-30 21:59'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - cas
  - gc
  - 'origin:noclock-audit'
  - 'area:gc'
  - 'complexity:medium'
  - 'risk:high'
  - 'confidence:plausible'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:1w'
  - '26.6:out-by-freeze'
dependencies:
  - CAS-30
priority: high
ordinal: 423000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** On marker-based releases, a delayed publisher can clear a garbage collection (GC) guard after GC accepts it. A later writer could adopt a blob that GC then deletes.

**Example.** A late `Clean` write can arrive after graduation while an exact body delete is pending.

**Goal.** Prove and fix the legacy marker races without weakening deletion safety. Check `extdrop` separately and measure the cost of repeated uploads.

Current intent-based CAS no longer has `reconcileMetaClean`: it reads an incarnation-specific intent (`CA/Pool/CasPartWriteTxn.cpp:433-460`). The following proposal applies to marker-based releases. Its claim that GC will eventually clear a live guard is incorrect on the base; the 2026-10-12 note below explains the required companion. Closure of `extdrop` remains to be proved.

**Details.**

Follow-up PR to CAS-30 PR1. Two accepted residuals of the CAS-30 spec (§10.2, r5): a publisher's `PUT Clean If-Match M` still in flight after the publisher finished (L1b: another GC write of the same round recreates the same content etag `M` on S3; L2: the publisher gave up, the marker is unchanged) lands after graduation accepted the marker, clears the guard, a later adopter takes the token, GC deletes it. Both need one HTTP write in flight longer than a GC interval; no backend bounds that.

Fix: the publisher never turns `Condemned` into `Clean`, on both paths of `reconcileMetaClean` in `PartWriteTxn::ensureBlobPresent`: the `readModifyWrite` fallback (W1: `if (observed.state == MetaState::Condemned) return std::nullopt;`) and the resurrect path's first `op.replace`. No new request, no format change. Cost: a live hash keeps its guard, so later writers of that hash republish instead of adopting until GC settles the entry - measure on the yardstick `dup_content` card. Per the CAS-331 study W1 also closes the `extdrop` residual (§10.1) - re-check with the r5 model rules (`pm_g1w1_extdrop*` cfgs; the equal-round byte ABA is gone once retries stamp the current round).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Own PR to antalya-26.6 after CAS-30 PR1
- [ ] #2 Model cfgs `pm_g1_late_resolved_stale`, `pm_g1_late_gaveup` and the extdrop cfgs green with the writer rule
- [ ] #3 Deterministic tests for L1b and L2 (late Clean after graduation) pass; yardstick `dup_content` and the write path show the republish cost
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
2026-10-07: issue https://github.com/Altinity/ClickHouse/issues/2486 (graduation read-ahead accepts the marker copy, not a GET at the gate) is the same residual seen from the gate side: model flag `MarkerPrefetch` (363b4193634) shows the read-ahead adds no loss class, the only violation is extdrop (10.1). This task closes it for good — after it a publisher never writes Clean over Condemned, so the age of the gate's read stops mattering. Comment-only follow-up: CAS-345.

2026-10-12 noclock audit (docs/superpowers/cas/2026-10-12-late-request-audit/objects/meta.md): CAS-334 closes S4–S7 (incl. extdrop and a late-applied `Clean`) but needs a GC companion: on the base GC never clears `Condemned` from a live hash (it removes the marker only after the body is gone), so after a resurrection every later writer re-uploads for the content's lifetime; "until GC settles the entry" in this task is wrong for the base. Companion: GC deletes the marker on spare/`Replaced`. The separate HEAD/GET race (S9) is its own task.

Wave 2 (docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-gc.md finding 1, inferred): the conflict-retry RMW in `reconcileMetaClean` clears a newly observed `Condemned` without republishing; after namespace removal cancels the task, GC condemns the body, the resumed task clears the marker, another writer adopts, exact deletion removes its body. Guard: never clear a newly observed `Condemned` without republishing afterwards; propagate cancellation into task admission. Deferred marker delete is CAS-360.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): no longer relevant. Evidence: `reconcileMetaClean` appears nowhere in `src`; `git log -S` shows it removed with `a4083790f132` "Switch CAS blob deletion from markers to deletion intents". `Pool/CasPartWriteTxn.cpp:ensureBlobPresent` probes and publishes by intent, no marker write. `MetaState` only in `Formats/CasBlobMetaFormat.*` and `Tools/CasMigratePool.cpp`. Left: Only the 26.6 marker line and any 26.8 marker deployment still have the race; freeze rules dropped the 26.6 half. Closed as not relevant on 26.8: the marker protocol is gone. The frozen 26.6 line keeps the old code; a fix there falls under the 26.6 freeze rule.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: cas-pr1: no reconcileMetaClean anywhere under src; Pool/CasPartWriteTxn.cpp PartWriteTxn::ensureBlobPresent (line 310) has no Condemned/Clean handling; MetaState is referenced only by Formats/CasBlobMetaFormat.* and Tools/CasMigratePool.cpp. Changes: area set to gc; size unset -> medium (M): if the premise survived: one fix plus model cfgs and tests; risk set to high; confidence set to plausible. Size: M. Links: Overlaps CAS-345 (comment-only follow-up that points here) and CAS-30; both cite the marker-based publisher path that this branch no longer has. Pointers stale: reconcileMetaClean, readModifyWrite fallback W1 in PartWriteTxn::ensureBlobPresent: not present in cas-pr1. Would settle it: Confirm the blob-intents work removed the publisher's .meta marker writes entirely (no other writer turns Condemned into Clean) and that CAS-30 residuals L1b/L2/extdrop have no equivalent in the inte….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: obsolete -> rewrite (high), CHANGED: generation 4 removes publisher reconciliation, but 26.6 and the checked 26.8 base still run it.
Size: M (unchanged). Estimate: 3–5 days.
Assessment: size M, estimate 3–5 days (bucket 1w), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Keep the data-loss residuals scoped to marker-protocol releases and make `extdrop` a separate proof obligation before accepting the writer rule.
Finding: Intent HEAD removed publisher reconciliation. 26.6 and the 26.8 base still clear Condemned through both paths.
Remaining work: On intent HEAD, close this marker-specific implementation scope and keep the existing tests and generation fence. On supported marker branches, first update and rerun the legacy model with the current CAS-30 and CAS-360 rules. Model the loaded-marker first write, the conditional absent-key create, conflict, unanswered write landing, durable removal and deposed same-round writes as separate actions.
Links: Depends on shipped CAS-30 and the marker-branch CAS-360 behavior. CAS-331 compares marker variants; CAS-345 remains relevant only on marker branches and should avoid promising unproved closure.
Owner questions: 1. Which marker-protocol deployments should receive a fix before intent migration (26.6 only / both 26.6 and the 26.8 marker line / neither, track the residuals until migration)?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-334
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: None.
Consequences: A later part can adopt a body that legacy marker GC deletes (data loss).
Exposure: Marker-protocol releases only, and only when a delayed or retried publisher overlaps a same-round marker rewrite or a namespace removal: a rare race.
Fix: No fix written; the legacy protocol change is 3-5 days per line and the study rates it too risky for a stabilization commit.
Effect on this task: The 26.6 half is dropped; the task continues for the 26.8 marker line only, or until intent migration.
---
<!-- COMMENTS:END -->
