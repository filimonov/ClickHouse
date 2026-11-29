---
id: CAS-406
title: "Simplify the mount renewal code after review"
status: To Do
assignee: []
created_date: '2026-10-18 20:59'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:mounts'
  - 'complexity:small'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1d'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2517'
priority: low
type: chore
ordinal: 509000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Apply the remaining review comments to mount renewal code.

**Why.** The request plane and retry policy are currently selected in several places.

**Goal.** Make the routing and result handling clearer without changing behavior.

**Details.**
- The runtime already calls the plane `lease_requests`; the renewer still calls it `open_requests`.
- Earlier task title: 'Apply the #2517 review refactorings to the CAS mount renewal'.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Follow-up to https://github.com/Altinity/ClickHouse/pull/2517 (approved by k-morozov with refactoring comments, no behaviour change). (1) rename MountLeaseRenewer::renewUntilDefinitive to renewUntilResolved; (2) say in the name or comment of Retry::untilLeaseSafe that its bound is an absolute lease deadline; (3) replace the bool until_definitive in MountLeaseRenewer::renewOn with a policy, as CasOperation::writeLoop does, and derive the Retry choice from it; (4) handle WriteResult alternatives with an exhaustive std::visit so a new alternative fails to compile; (5) rename the open_requests plane to lease_requests; (6) rename Retry::attempt_spacing_ms / kDefinitiveAttemptSpacingMs to reissue_interval_ms. CasMountRuntime.cpp:620 (requests used inside methods are not obvious): no concrete proposal; leave and answer on the PR.
- Update 2026-11-21: Remaining scope: item 5 (open_requests -> lease_requests) is already done in Pool/CasMountRuntime.h; items 1, 3, 6 (renewUntilDefinitive, until_definitive flag, kDefinitiveAttemptSpacingMs) still present as of this pass; items 2 and 4 not checked.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No behaviour change: CAS* release + ASan gates green, models untouched
- [ ] #2 Each review comment answered on #2517 with the commit that addresses it, or why not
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
Central change (review comment at CasMountRuntime.cpp:620, also covers comments 1, 3, 5): the renewal's request plane and retry policy are decided in three places — the method name (renew = fenced mount_requests, renewForRemount and renewUntilDefinitive = open_requests; CasServerRoot.cpp:1620-1632), the until_definitive flag in renewOn, and renewalEnvironment(worker_call) — so the caller at CasMountRuntime.cpp:620-624 cannot see that the background renewal runs outside the mount fence while the startup one runs under it. Replace the three methods and the flag with one renew(MountRenewMode, environment), enum MountRenewMode { Bounded (fenced plane, untilLeaseSafe: startup, decommission admin), Remount (lease plane, untilLeaseSafe: fence still latched lost), UntilResolved (lease plane, until a definitive answer: background) }. The renewer maps mode to (plane, Retry) in one switch without default; the runtime maps RenewalDriverState and bounded_background_renewal to a mode in one switch. Callers still name a situation, never a plane. No behaviour change.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasMountRuntime.cpp still calls renewer->renewUntilDefinitive; Backend/CasRetry.h still has kDefinitiveAttemptSpacingMs and attempt_spacing_ms (items 1, 6 open); item 5 is done: the plane is named lease_requests (CasMountRuntime.h). Changes: size unset -> small (S): renames plus one mode enum, no behaviour change; risk set to low; confidence set to solid; type task -> chore: no-behaviour-change refactoring; description: Update paragraph appended. Size: S.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 6–8 h + CI.
Assessment: size S, estimate 6–8 h (bucket 1d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Consolidate the renewal mode mapping and result handling in a behavior-preserving PR before CAS-407 revisits the request planes.
Finding: The plane rename stops at the runtime. Renewal routing, explicit deadline wording, exhaustive results and spacing names remain.
Remaining work: Use the task's three-mode enum with an exhaustive selection at the renewer, mapping bounded to fenced plus `untilLeaseSafe`, remount to lease plane plus `untilLeaseSafe`, and until-resolved to lease plane plus unbounded settlement. Keep driver environment derived from the caller role so stop, park and refusal pause work the same for the bounded admin worker.
Links: #2517 shipped as `9e540342644` on 26.6 and `eec06c40971` on 26.8. CAS-407 explicitly depends on this task and owns the behavior-changing single-plane question. CAS-389 shares the liveness and farewell path and CAS-403 shares the driver.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-406
---
<!-- COMMENTS:END -->
