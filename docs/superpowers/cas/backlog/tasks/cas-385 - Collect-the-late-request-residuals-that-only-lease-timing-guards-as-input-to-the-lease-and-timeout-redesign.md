---
id: CAS-385
title: "Decide how to handle late requests across mount lifetimes"
status: To Do
assignee: []
created_date: '2026-10-13 10:25'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'origin:noclock-audit'
  - 'area:mounts'
  - 'complexity:medium'
  - 'confidence:plausible'
  - 'impact:data-loss'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: medium
type: design
ordinal: 479000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Collect races where a delayed request can affect a later mount.

**Why.** These cases need an explicit safety decision in the lease and timeout redesign.

**Goal.** For each case, accept and document the risk or choose a design that closes it.

**Details.**
- Earlier task title:  Collect the late-request residuals that only lease timing guards, as input to the lease and timeout redesign.
- Historical task description and proposals follow. Dates, measurements and code claims refer to the time stated; current corrections are above.
- Inputs for the paused mount-lease series (docs/superpowers/cas/2026-10-12-mount-lease-series-state/README.md) and CAS-343. Each entry is a race that no store precondition closes; only the admission fence (local lease timing) stops a paused process. Decide per entry: accept and document, or close by design.
- - Decommission admin paused before its LIST of roots/<srid>/: meanwhile the decommission is rerun to a clean farewell, the srid is re-added, and the new member writes roots objects. The old admin resumes, lists and deletes them. roots/ keys carry no epoch, so the store cannot tell lives apart. Source: review of docs/superpowers/specs/2026-10-13-cas-member-lifecycle-design.md (tmp/noclock/lifecycle/review-codex.md finding 2, review-opus.md finding 3). Owner decision 2026-10-13: document and track here.
  - A late drain attempt that hits identical roots/<srid>/ bytes after a rejoin.
  - A tombstone left over a live successor if the decommission tool dies before its rollback (availability only).
  - A blind rerun after a killed tool and a rejoin drains the rejoined member. Operator rule: check system.cas_mounts first.
  - Old-binary races during a rolling upgrade.
  - A 26.6.4 starter paused across a decommission and racing rejoins (mixed-version only).
  - The remaining late-request classes listed in docs/superpowers/cas/2026-10-12-late-request-audit/README.md.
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
2026-10-14: removed the zombie create/mint bullet (counter or slot): obsolete, because the slot is never absent after PR B https://github.com/Altinity/ClickHouse/pull/2567. Added the five entries from the member-lifecycle spec (late drain after rejoin, tombstone over a live successor, blind rerun, old-binary rolling-upgrade races, 26.6.4 starter across decommission and rejoins).

2026-10-17: three residuals from the PR C review (https://github.com/Altinity/ClickHouse/pull/2574), not coded, listed in its PR body. (1) A rerun over a verified retirement racing a same-uuid rejoin can land its tombstone on the rejoined owner and downgrade the retirement to unverified; the rerun rule forbids a rerun outside system.cas_mounts state retiring, and the tombstone on the admin's fenced plane (PR #2567) narrows the window. (2) A new-uuid rejoin's mount write races another starter's full rejoin, claim and farewell between our owner read and our mount write: our clean body then sits under their owner until their next start reclaims it, and a DROP POOL MEMBER of them in that window is refused. (3) A 26.6.4 admin running DROP POOL MEMBER concurrently with a same-uuid rejoin: 26.6.4 tombstones last, so the rejoin may proceed over deleted epoch and mount; rolling-upgrade rule: decommission only from upgraded servers.

Accepted residual from CAS-487: a superseded writer whose `CLOCK_BOOTTIME` undercounts can acknowledge an append into a slot that GC has reclaimed. The mount lease is the only fence. No test characterizes it.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Task text and notes only: a collection task whose listed residuals are accepted-and-documented races; the 2026-11-15 note adds a further accepted residual. Changes: area set to mounts; size unset -> medium (M): decide per entry: accept or close by design; risk set to medium; confidence set to plausible; impact:data-loss; label needs:decision; type unset -> design: decisions per residual, no code. Size: M. Would settle it: Whether the paused mount-lease series (docs/superpowers/cas/2026-10-12-mount-lease-series-state/README.md) has resumed; the task is input to it. Owner question: For each listed late-request residual, accept and document it, or close it by design in the lease redesign?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 13–20 h register.
Assessment: size M, estimate 13–20 h (bucket 2-3d), complexity medium, risk medium -> high, certainty high.
Recommendation: needs owner decision: Refresh the inventory on the generation-4 branch and ratify the remaining timing and operator assumptions before changing the lease contract.
Finding: Exact-life catalog drain is pinned. Epochless roots and multi-key rejoin still have distinct send, apply and rerun residuals.
Remaining work: Update the October residual matrix with separate columns for pre-send admission, conditional apply, post-response acknowledgement, and manual rerun. Record the release bounds and the owner decision for each. Start from the existing docs and fixture evidence.
Links: Inputs to CAS-343 and CAS-405.2/405.3/405.4. Coordinate CAS-370, CAS-367, CAS-454 and CAS-487. CAS-366's old checkpoint refusal was superseded on 26.8. No code stabilization commit until a single closure is selected.
Owner questions: 1. For each roots, tombstone, two-key rejoin, mixed-version, raw-file, catalog and reclaimed-seal entry, retain the documented envelope/operator assumption or commission a separate protocol closure? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-385
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Collects the late-request residuals that only lease timing guards, as input to the lease and timeout redesign. Other tasks of the item: CAS-343, CAS-486, CAS-370, CAS-454, CAS-456, CAS-371.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
