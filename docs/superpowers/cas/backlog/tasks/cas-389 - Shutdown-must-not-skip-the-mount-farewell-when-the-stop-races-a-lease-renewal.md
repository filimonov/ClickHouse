---
id: CAS-389
title: "Preserve the mount farewell when shutdown races renewal"
status: To Do
assignee: []
created_date: '2026-10-14 17:03'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:1w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2567'
priority: low
type: bug
ordinal: 487000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A shutdown can skip the clean mount farewell if renewal is in flight.

**Example.** Stopping just after a renewal write is sent can leave the mount unfarewelled.

**Goal.** Complete a safe farewell when shutdown and renewal overlap.

**Details.**
- `stopBackgroundWorkers` already joins the workers. A stop can still invalidate the result of an already-sent renewal. The cause-1 behavior is present on the checked release lines, even though the original commit is not an ancestor. The original proposal cites a 20 ms delay and 9 of 30 runs; that frequency has not been independently verified.
- Earlier task title: Shutdown must not skip the mount farewell when the stop races a lease renewal.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Cause 1: the stop flag is read before admission. Fixed in PR B commit 1a9f1fe5bcd; present on the release line since 37c9bd4356b; cherry-pick candidate.
- Cause 2: a stop after the renewal write was sent ends the renewer terminally and skips the farewell. Fail-safe, but the mount is left unfarewelled. Options:
  (a) stopBackgroundWorkers waits for an in-flight renewal (recommended);
  (b) postCommit refuses only on fence loss;
  (c) read the slot before the farewell;
  (d) document it. Interim (d) is in PR B's two tests, which tolerate the race.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Use a deterministic test to verify safe settlement of an in-flight renewal and a clean farewell.
- [ ] #2 Remove PR B test tolerances for the race.
- [ ] #3 Verify the cause-1 admission fix on each target release line.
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
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: commit 1a9f1fe5bcd (cause-1 fix, PR B) is not in the checked branch; stopBackgroundWorkers shows no wait for an in-flight renewal in the excerpt checked. Changes: none. Links: Task has no complexity/risk labels. Would settle it: read of stopBackgroundWorkers and the renewer postCommit path on this branch to confirm cause 2 still skips the farewell.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> M (label updated). Estimate: 2–3.5 d.
Assessment: size M, estimate 2–3.5 d (bucket 1w), complexity medium, risk high, certainty high.
Recommendation: rewrite the task: Keep the post-send shutdown race, mark the pre-send fix shipped, and make the regression deterministic.
Finding: Workers already join and the pre-send fix shipped. Post-send liveness still discards a committed renewal and suppresses farewell.
Remaining work: Separate stopping future renewals from settling an in-flight renewal in `CasMountRuntime` and `MountLeaseRenewer`. Prefer a shutdown-only, lease-bounded settlement path. Close admission to new PUT attempts and remounts, but allow an already-sent attempt to return its confirmed token or finish exact-key settlement within the remaining safe budget. Keep fence generation, park, terminal lifecycle and lease gates authoritative.
Links: CAS-388.1 shipped PR B. CAS-403 overlaps stop/remount driver state, CAS-179 owns independent ref-writer drain safety, CAS-147 covers SQL/watchdog shutdown, and CAS-296.1 needs a verified unmount outcome. No prerequisite for the narrow fix.
Owner questions: 1. For an ambiguous in-flight renewal at stop, should shutdown spend the remaining lease-safe budget on exact settlement or leave the slot unclean promptly? The answered-success case can be fixed under either policy.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-389
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н3, gate G1: no silent wrong result or data loss).
What a user meets: A clean farewell at shutdown while a snapshot write is in flight; `FORGET` against a remount; a build after a cancel.
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Shutdown must not skip the mount farewell when the stop races a lease renewal. Other tasks of the item: CAS-179, CAS-381, CAS-379.
Needs: An experiment: tests with a delayed store (from CAS-179) where the snapshot write arrives after the farewell.
---
<!-- COMMENTS:END -->
