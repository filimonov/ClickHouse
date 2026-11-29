---
id: CAS-460
title: "Share the decide-again loop when another caller needs it"
status: To Do
assignee: []
created_date: '2026-11-11 17:18'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-368
priority: low
type: chore
ordinal: 564000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Extract the decide-again write loop if another engine caller needs it.

**Why.** Duplicating retry bookkeeping would make the code harder to maintain.

**Goal.** Keep retry policy and counters consistent across future callers.

**Details.**
- `Retry::resend_unresolved = false` (CAS-368) is honored by every write verb in `writeLoop`. `casUpdateImpl` owns the decide-again loop and mutates `attempts_already_sent` on a policy copy.
- The old text said `pauseBeforeRedecide` in `CA/Backend/CasRequests.cpp` rebuilt a partial `WriteState`, counted a re-decide as a reissue, and ignored `attempt_spacing_ms`. That helper no longer exists; reassess the current counters and pause before extracting a helper.
- The old text also identified `casAdmitEntry` as a likely second caller that resends a fixed row. It now calls `casUpdateImpl` and shares its read-before-retry loop.
- A separate engine caller might otherwise duplicate the loop, counter arithmetic and pause gate. No engine helper has been built for that future case.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Trigger: a second call site needs `resend_unresolved = false`; until then the task stays open with no code
- [ ] #2 One engine helper owns the loop, `attempts_already_sent`, the pause and the counter choice; `Retry` stays immutable for callers
- [ ] #3 A re-decide is not counted as a reissue
<!-- AC:END -->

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
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: the trigger has not fired: the decide-again loop (attempts_already_sent accumulation, Pool/CasRefCatalog.cpp:185-197) is still reached only through casUpdateImpl, and the only other resend_unresolved=false setter (CasRefCatalog.cpp:337) goes through casUpdateImpl too; pauseBeforeRedecide still at Backend/CasRequests.cpp:491. Changes: type feature -> chore: deferred refactor with no behaviour change; 'feature' does not fit. Links: waits for a second caller such as casAdmitEntry; depends on CAS-368.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 6–9.5 h after trigger.
Assessment: size S -> M, estimate 6–9.5 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: defer: Keep the extraction gated on a second production operation that must regenerate the candidate after an unresolved write.
Finding: Namespace birth remains the sole opt-out. Its redecision uses a reissue counter and does not carry spacing state.
Remaining work: Once the second caller is identified, put the frozen bound, offset and pacing state in a backend helper that invokes one caller-supplied decision/submission per turn. Preserve the lane turn boundary, committed-by-read settlement, per-attempt provenance, catalog outcome mapping, and the distinction between an unsent read failure, a clean conflict and a sent ambiguous attempt.
Links: Depends on the shipped CAS-368 write behavior. CAS-449 covers the erased-incarnation interleaving. CAS-456 owns delayed first application. No independent stabilization commit before the trigger.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-460
---
<!-- COMMENTS:END -->
