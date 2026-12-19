---
id: CAS-2.2
title: Explain how to diagnose suppressed GC rounds
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-19 00:15'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - src/Common/ProfileEvents.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
parent_task_id: CAS-2
priority: low
type: chore
ordinal: 8000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The current counter description does not tell operators where to find held namespaces. Earlier release descriptions also called suppression normal on every fold.

**Example.** `CASGCClampSuppressedPasses` rises, but its description does not point to `tables_held` to help diagnose the hold.

**Goal.** Explain the current suppression causes and where to investigate them. Match the wording to each release's behavior.

**Details.**
- 26.6 wording port: dropped by the release freeze
- Current `src/Common/ProfileEvents.cpp:888` no longer says every fold is suppressed. It names incomplete frontier, held namespace, unconfirmed parent and stop during intake. The old three-condition description below is historical.
- The current description omits the fold seal hold set and `fold_ref_intake` / `tables_held`. The deep study reports that 26.6 and 26.8 release refs still need the earlier wording corrected.
- Earlier finding: The description at `src/Common/ProfileEvents.cpp:842` still says the counter fires on "EVERY folding round by construction"
because the destructive gate is "shut unconditionally". Since the universe-authoritative flip (`58fd482a800`) the gate is
conditional: `suppress_destructive = anomalies || carried_holds || frontier_incomplete` (`CA/Gc/CasGc.cpp:3203-3204`).
An operator reading `system.events` is told a nonzero value is normal when it now signals a real hold.
The pointer to the fold seal's hold set and the `tables_held` column stays useful.
- Provenance: BACKLOG/operability-and-introspection.md#gc-health-zero-is-ambiguous (the audit's fifth claim, 'NOT a defect' paragraph); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The description states the current branch-specific suppression conditions and that a counter increase means rounds withheld deletes
- [ ] #2 The pointer to the fold seal hold set and `tables_held` is kept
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

Identifier trace: the earliest docs mention of `system.events` is 2026-06-15 (6e28ecaaed5); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01: added the 26.6 freeze line to the Details; criteria unchanged.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit a531ef0e7f0c; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The `CASGCClampSuppressedPasses` event was removed by `12839ffad898` (PR 3122). Source commit `c04c1510b1b2` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 src/Common/ProfileEvents.cpp:887 now lists anomaly / held namespace / unproven frontier / unconfirmed gc/state HEAD and says a healthy round does not count; introduced in f600bbd63ab. Changes: none. Pointers stale: ProfileEvents.cpp:842 is now line 887; CasGc.cpp:3203-3204 not rechecked. Would settle it: AC#2 asks to keep the pointer to the fold seal hold set and tables_held; the new text points to suppress_destructive, frontier_complete, parent_unconfirmed instead and does not mention tables_held. O….
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: intent HEAD corrected the purpose, but the requested hold pointers are missing and both release refs still describe unconditional suppression.
Size: XS -> S (label updated). Estimate: 1–1.5 h + CI.
Assessment: size XS -> S, estimate 1–1.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Keep the hold-diagnostic wording follow-up on intent HEAD and record branch-specific description corrections for 26.8 and 26.6.
Finding: Intent HEAD has the four causes but omits hold pointers. Both Antalya release descriptions still say every fold.
Remaining work: In `src/Common/ProfileEvents.cpp` and the matching metrics table, retain the four HEAD terms and add one sentence pointing to `fold_ref_intake` / `tables_held` for the tally and the fold seal for each held namespace's cause. On each release line use the three terms its producer actually evaluates and preserve the existing hold pointers. Describe a count delta as folds that withheld work.
Links: Child of CAS-2 and required for its child-task criterion. CAS-236 already assigned its ProfileEvents fragment here. CAS-511 overlaps only in one cause of incomplete frontier. No prerequisite for the wording corrections.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-2.2
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: A stale event description.
Exposure: Operators reading event docs.
Fix: 1-1.5 h wording.
Effect on this task: The 26.6 description correction is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
