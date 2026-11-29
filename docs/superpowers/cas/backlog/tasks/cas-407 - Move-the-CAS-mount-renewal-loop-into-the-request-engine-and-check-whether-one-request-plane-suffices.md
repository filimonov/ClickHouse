---
id: CAS-407
title: "Model whether mount renewal can use one request plane"
status: To Do
assignee: []
created_date: '2026-10-18 21:13'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:none'
  - 'area:mounts'
  - 'complexity:medium'
  - 'risk:high'
  - 'confidence:speculative'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
dependencies:
  - CAS-406
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2517'
priority: low
type: research
ordinal: 510000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Study moving the renewal retry loop into the request engine.

**Why.** A single request plane may simplify the implementation, but could change admission safety.

**Goal.** Model the safety properties first and change the code only if they hold.

**Details.**
- Earlier task title:  Move the CAS mount renewal loop into the request engine and check whether one request plane suffices.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Review simplification 6 of https://github.com/Altinity/ClickHouse/pull/2517: the until-definitive loop in MountLeaseRenewer::renewOn (refusal pause, read-to-observe, same-tuple reissue) belongs in CasOperation's write loop. Open question to settle first on the models: the startup and bounded (decommission admin) renewals run on the fenced mount_requests plane, while the remount re-anchor already runs on the open lease plane bounded only by untilLeaseSafe and its liveness predicate. If CaMountRenewRetryCore and CaRenewalDriver show that the liveness predicate covers what the mount fence adds for startup (generation and lost checks), the renewer can drop mount_requests and use one plane. That is a behaviour change: model first, then code. After CAS-406.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Model result: startup renewal on the lease plane keeps LateSuccessNeverOpensWrites and NoAuthorityAfterEntitledTakeover, or a counterexample shows why the fenced plane is needed
- [ ] #2 If one plane suffices: renewer holds one CasRequests; else a comment at the mode table states what the fence adds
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
2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 adds owner checks to `CasOperation`'s write loop: after a failed attempt a query's stop vetoes the resend, and a background owner in scope ends the loop with `ABORTED` (`Backend/CasOwner.h`). Mount renewal is outside every owner stop, and pool teardown reaches it only through liveness. Moving the until-definitive renewal loop into `writeLoop` must keep it that way: run it under `OwnerScope::shared` or on a thread with no owner, and keep `gate`, `Liveness` and renewal free of owner checks.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text; CAS-406 (declared dependency) not complete: renewUntilDefinitive still in CasMountRuntime.cpp; no model result recorded. Changes: size unset -> medium (M): model run plus a behaviour-changing refactor; risk set to high; confidence set to speculative; type task -> research: first deliverable is a model check, code only if it passes. Size: M. Would settle it: model result for AC1 (CaMountRenewRetryCore / CaRenewalDriver on one plane).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 3.5–5.5 d + CI.
Assessment: size M, estimate 3.5–5.5 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: schedule: Model the admission change after CAS-406 and keep the request-engine extraction independently reviewable.
Finding: The fence adds a post-commit admission check. The archived driver model omits startup and request effects.
Remaining work: After CAS-406, model current and proposed admission with explicit startup arm, direct/armed admin modes, captured generation, lost, stop/park, deadline and response/settle ordering. Include conditional landing after local cancellation, takeover on a moved token, and an old generation crossing a re-arm. Add witnesses for a useful startup redo and unchanged ordinary recovery.
Links: CAS-406 is the hard prerequisite. CAS-403 shares the driver and already owns the known stop/install exception. No other hard dependency found. Dedicated model/engine work, outside stabilization.
Owner questions: 1. If the model supports moving startup only, keep both planes for armed admin/direct calls or require a single policy with equivalent mode-specific guards before reducing the renewer's plane references?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-407
---
<!-- COMMENTS:END -->
