---
id: CAS-479
title: Test cold admission during a partial remote sweep
status: To Do
assignee: []
created_date: '2026-11-13 04:38'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'origin:review'
  - 'confidence:plausible'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies: []
priority: medium
type: research
ordinal: 584000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Test cold admission while remote garbage collection partly sweeps a namespace life. A life is one incarnation of a namespace.

**Why.** The historical review identified a possible unreachable file leak in this race. Current recovery confirms the exact life after the walk.

**Goal.** Reproduce the partial sweep and verify that the current confirmation rejects the erased life. Check the related reader case too.

**Details.**
- The following describes the earlier hypothesis, not current proven behavior. The full-sweep test is now `ColdWriterCannotWriteIntoALifeFullySweptByARemoteLeader`.
- The historical hypothesis came from code reading (re-review of the wave 1 final fix, tmp/prbundle/wave1/final/rereview.md, finding N1): it proposed that when a remote GC leader sweeps a life while this server admits it cold, and the sweep is partial (the _ckpt delete leaked while the page's stream keys were batch-deleted), the checkpoint has no committed_through, recovery takes no catalog cut, the never-born state is not terminal, and a namespace-file write can land in that life. The file is unreachable and a later janitor pass sweeps it; the write linearizes before the DROP, so the effect is a leak, not a wrong read. The gtest ColdWriterCannotWriteIntoALifeSweptByARemoteLeaderDuringItsAdmission covers only a fully swept life. Build the partly swept shape as a gtest, pin what happens, and decide whether the cold path needs a catalog cut before a namespace-file write. Predates wave 1 of PR https://github.com/Altinity/ClickHouse/pull/2831.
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
2026-11-13: related, same re-review (needs verification 2, predates wave 1): a reader of namespace files that hits a resident runtime which cannot recover (its checkpoint was swept) gets CORRUPTED_DATA until eviction, a remount, or a writer's namespaceLife call detaches the runtime; the reader path (namespaceFilesLifeIfReadable) has no catalog check of its own. Decide together with the partly swept case.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (4cbc68ece4ed). A reader over a resident runtime is not covered. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no gtest named for a partly swept life under src/Disks/tests (searched PartlySwept/PartiallySwept and the fully-swept test name: none matched by name). Changes: size unset -> medium (M): gtest for a new shape plus a decision on a catalog cut; risk set to medium; confidence set to plausible; type unset -> research: reproduce, pin, decide. Size: M. Would settle it: the fully swept gtest ColdWriterCannotWriteIntoALifeSweptByARemoteLeaderDuringItsAdmission was not found by name either; check it is still present under another name.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: both 26.8 refs now confirm the exact life after recovery, and the named full-sweep test exists under its revised name.
Size: M -> S (label updated). Estimate: 5–8 h for 26.8 test.
Assessment: size M -> S, estimate 5–8 h (bucket 1d), complexity medium, risk medium -> low, certainty high.
Recommendation: rewrite the task: Keep the real partial-sweep case as a focused regression of the delivered recovery check, and track any 26.6 port with the namespace retirement work.
Finding: Post-walk confirmation already refuses the erased life on 26.8. The exact partial-sweep fixture remains open.
Remaining work: Extend the two-Pool fixture near `ColdWriterCannotWriteIntoALifeFullySweptByARemoteLeader`. Park after the writer has copied its first catalog response. Drop and run real remote GC with a key-specific retained-checkpoint fault, using the janitor batch tests' virtual retry clock if the injected failure retries.
Links: CAS-378 owns local retirement and the 26.6 port assessment. CAS-478 covers a previously recovered warm handle. The focused 26.8 regression fits a standalone stabilization commit.
Owner questions: 1. Should the remaining card cover only the 26.8 partial-sweep regression, or also require a coordinated 26.6 backport with CAS-378?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-479
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed.
Consequences: The partial-sweep write that motivated the card is not established on 26.6.
Exposure: Not established on 26.6.
Fix: 1-3 days for a 26.6 audit and port.
Effect on this task: The 26.6 port is dropped; the 26.8 regression continues.
---
<!-- COMMENTS:END -->
