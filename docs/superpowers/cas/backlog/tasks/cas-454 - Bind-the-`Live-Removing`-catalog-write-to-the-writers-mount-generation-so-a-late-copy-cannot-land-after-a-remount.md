---
id: CAS-454
title: Prevent an old removal write from affecting a remounted table
status: To Do
assignee: []
created_date: '2026-11-11 16:16'
updated_date: '2026-11-27 00:36'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'complexity:large'
  - 'touches:format'
  - 'needs:decision'
  - 'origin:late-request-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: low
type: bug
ordinal: 558000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A delayed namespace removal can land after the disk remounts. It can mark a table as removing while the new mount is writing.

**Example.** `DROP` sends `Live -> Removing` but its outcome is unknown. After remount, the old request lands and a later append stops.

**Goal.** Prevent stale removal requests from retiring a table used by a new mount. Cover runtime detachment as well as remount.

**Details.**
- A format change is one proposed solution, not an established requirement. Terminal-first ordering may make the late write harmless without changing the catalog format. See the notes and `CAS-542`.
- `dropNamespaceImpl` (`CA/Pool/CasRefLedger.cpp`) keeps the write lane closed when the outcome of `beginRemoving` is unknown. The in-memory flag dies with the runtime: after a remount the lane is open again, and a wire request of the old mount generation can still land and move the row to `Removing` under live writes. The original proposed durable fix needed a format change: a catalog revision or a `removal_by` field carrying the mount generation, checked by whoever acts on a `Removing` row. The catalog format has been frozen since 26.6.4, so that proposal needs a versioned change and compatibility plan. Decision of CAS-367 acceptance criterion 3: not done in the late-request audit bundle; the lane stays closed until a retried removal completes or the disk is remounted. Provenance: tmp/noclock/drafts/prep/367/REVIEW.md (needs verification).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A `Live -> Removing` write sent by a mount generation that has since been replaced cannot retire a table the new generation writes to (model or gtest)
- [ ] #2 The format change has a compatibility plan for pools written by older binaries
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
2026-11-12: the final review of the late-request bundle (branch `fix/antalya-26.8/cas-late-request-audit-bundle`) raised the gap this task owns three times. After that branch a lane closes only when a `Live -> Removing` write was really sent, and the two ways out are a retried `DROP` that completes or a remount. Nothing bounds how long the sent write can stay in flight relative to the remount (`Retry::standard`, not lease-bound), so a copy that lands after the remount still stops the table at a later append. `docs/en/antalya/cas/architecture/namespaces.md` states this residual. The reviewers also asked for a time bound or a background resolver for the closed lane; both were declined because a wait cannot prove that the write will not land. Binding the write to the mount generation is the fix that removes both the residual and the need for the closed lane to outlive the mount.

CAS-487 does not deliver this task: Part B was split off. When Part B lands, the terminal record is written first, so a late `Live -> Removing` catalog write is harmless and no format change is needed. A write from an older build remains a residual (spec sections 5 and 8).

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) keeps `removal_write_may_land` and adds `removing_observed` (c821aece830). A `beginRemoving` that lands after a remount leaves the row `Removing` under an open lane until a restart, a remount, a retried `DROP` or the GC leader's next round (accepted residual, d0e2d1a80bd). fc82bf0d80b latches a `Removing` row at the recovery confirmation.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 keeps the lane closed after ANY sent `Live -> Removing` write that failed, not only one with an unknown outcome, until the `DROP` is retried or the disk is restarted. A second way to lose that latch without a remount is filed as CAS-542: GC's `CasRefLedger::reconcileCatalogCut` on a stale catalog cut detaches the closed runtime while the write is in flight. A durable fix here should cover both.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.h:1001 removal_write_may_land is still the in-memory flag; task note 2026-11-17: PR 2831 keeps it and accepts the residual (d0e2d1a80bd); CAS-487 Part B does not deliver binding to the mount generation. Changes: none. Links: residual is documented in docs/en/antalya/cas/architecture/namespaces.md; related CAS-487 Part B, CAS-367. Owner question: Bind the Live->Removing write to the mount generation with a versioned catalog change, or keep the documented residual?
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 8–13 d.
Assessment: size L, estimate 8–13 d (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: If the residual must be closed, design terminal-first removal and an upgrade barrier before committing to a new catalog field.
Finding: Remount clears the lane guard without changing the catalog token. Terminal-first removal remains deferred.
Remaining work: First add a deterministic before/after control in `gtest_cas_ref_writer.cpp`: hold the conditional write, remount, verify the same life received a real positive append, then deliver the original condition and check continued admission, cold recovery and GC.
Links: CAS-367 owns the in-mount guard and warning already present on HEAD. CAS-487 and CAS-488 removed the warm positive append's catalog read, leaving the terminal-first portion of the original design open.
Owner questions: 1. Keep the documented availability residual, or schedule terminal-first removal with coordinated upgrade and fencing of legacy writers? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-454
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Binds the `Live Removing` catalog write to the writer's mount generation so a late copy cannot land after a remount. Other tasks of the item: CAS-343, CAS-486, CAS-385, CAS-370, CAS-456, CAS-371.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
