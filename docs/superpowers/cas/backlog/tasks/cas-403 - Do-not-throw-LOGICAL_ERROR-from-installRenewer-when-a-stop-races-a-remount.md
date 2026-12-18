---
id: CAS-403
title: Avoid an exception when shutdown races a remount
status: To Do
assignee: []
created_date: '2026-10-16 00:29'
updated_date: '2026-12-18 22:06'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies: []
priority: low
type: bug
ordinal: 501000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Shutdown can race a remount and trigger a logical error exception.

**Example.** A remount installs its renewer after the driver has entered `Stopping`.

**Goal.** End the remount safely when shutdown has already begun.

**Details.**
- The `LOGICAL_ERROR` is caught by the release remount loop. Debug and sanitizer builds can terminate. The timing and end-to-end production impact remain unverified.
- Earlier task title: Do not throw LOGICAL_ERROR from installRenewer when a stop races a remount.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Found by the TLA run for PR #2517 (model CaRenewalDriver, config finding_install_after_stop, branch models/mount-lease-series-v2 @1e4f3222015). Pre-existing at altinity/antalya-26.6-20261008: the remount worker is in Pool::tryRemountOnce after the claim when stopBackgroundWorkers sets the driver to Stopping; the next installRenewer throws LOGICAL_ERROR (it requires Dormant/Parked). remountLoop catches it in release builds; debug and sanitizer builds abort. Not reproduced by a test yet.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest reproduces the stop-during-remount race and the remount ends without LOGICAL_ERROR (death-test split under DEBUG_OR_SANITIZER_BUILD for the red run)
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
2026-10-17: the PR #2567 fix round hit the same stop-vs-remount race in a new test (admin self-remount during teardown after a fake-clock jump: release teardown hung watching its own body on a frozen clock; with the slot fenced, ASan hit this LOGICAL_ERROR). Latent in DrainStopsOnTheAdminLeaseFence and DrainStopsWalkingAfterTheFirstRefusedDelete. Also: the remount's observation sleep ignores a stop request, so a production teardown can wait up to the observation window.

2026-10-17 correction: the two DrainStops* tests do NOT reach the race (their tombstone lands before the clock jump, so the admin's remount stops at claimOwnerOrThrow on the retired owner). Production trigger after PR #2567's fenced tombstone: the admin's lease lapses before the tombstone, the refused tombstone leaves the owner unretired, and the admin's self-remount passes claimOwnerOrThrow while the run tears down → installRenewer during Stopping. Availability only (remount-worker exception, possible teardown delay, reruns refused until GC fences the slot); no data loss.

2026-10-18: fix on fix/antalya-26.6/cas-403-install-renewer-during-stop @84c1b5f43982 (ABORTED instead of LOGICAL_ERROR); release 2669, ASan 2673. Needs #2517 and PR B. Local, not pushed. Review and body tmp/small-fixes/cas-403/.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit f5f59aedba8f; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

Reopened 2026-12-18. The fix was committed only on the local branch `work/antalya-26.8/cas-stabilization-small-2` (never pushed, no pull request) and is not in `antalya-26.8` at `8d82ccf86e4c`. Owner decision 2026-12-18: a narrow corner case; it stays in the backlog and is not carried over with the cleanups, tests and docs of that branch. Source commit `0d312b044618`; it needs rework: the renewal driver moved to `Pool/CasMountRuntime.cpp:397-443`. Without it a stop that races a remount gives a `LOGICAL_ERROR` exception.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasMountRuntime.cpp:446-452 installRenewer still throws LOGICAL_ERROR unless the driver is Dormant or Parked; fix 84c1b5f43982 is on an unpushed 26.6 branch, not here. Changes: size unset -> small (S): one throw site plus a gtest with death split; risk set to low; confidence set to solid; impact:availability; type unset -> bug: type missing; behaviour wrong today. Size: S.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + gates.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Port the reviewed local cancellation fix to 26.8 and backport it to 26.6 after qualifying the current handoff and observation tests.
Finding: Both refs still throw at install, start or redo. Local 84c1b5f also makes remount observation interruptible.
Remaining work: Port the stop check under `driver_mutex` at install, start and remount-only redo. Use `ABORTED` for stop and preserve the invariant assertions for genuine invalid ownership. Route only the remount observation poll through a condition-variable wait that checks the sticky stop flag. Preserve the existing startup wait and do not shorten the observation threshold for a claimant that continues.
Links: Historical patch was based on the old 26.6 review branch after #2555 and task notes name #2517 and PR B. The relevant driver states, stop flag and CV already exist on the checked refs. CAS-406 refactors the same renewal paths.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-403
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: None needed in release builds.
Consequences: A stop racing a remount throws `LOGICAL_ERROR` (an exception in release, an abort in debug and sanitizer builds) and can delay worker join.
Exposure: Shutdown during a self-remount.
Fix: Reviewed local patch, 5-8 h.
Effect on this task: The 26.6 backport is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
