---
id: CAS-417
title: >-
  A Move whose acknowledgement and verifying read were both lost leaves the
  final-name ref behind a failed rename
status: To Do
assignee: []
created_date: '2026-10-22 23:27'
updated_date: '2026-11-22 10:34'
labels:
  - 'area:write-path'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:review'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:1w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies:
  - CAS-346
priority: medium
type: bug
ordinal: 520000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`moveRefExact` appends the Move through `appendRefOps`. The ledger already does a resolve-before-reissue read inside the attempt, so a landed write that is readable is reported as success; only when the PUT acknowledgement AND that read are lost does the lane wedge and the call throw write-retry-later (`NETWORK_ERROR`) although the record is durable. `MergeTree` then treats the rename as failed: the in-memory part keeps `tmp_*`, rollback renames `tmp_*` to `delete_tmp_*` (the source is gone, `moveDirectory` returns silently), and after a restart the final-name ref loads as a real part (replicated: detached as unexpected) — rows of an INSERT that reported an error appear.

A completion check inside `moveRefExact` (mirroring `republishRef`'s NETWORK_ERROR branch) does not help: `resolveRef` is an in-memory read of a lane that is still wedged, so it sees the pre-Move state; the wedge is settled only by the next append (`resolveWedgeOnce`). Candidate designs: (a) the one-shot disk transaction that performed the rename records `{dst, expected}` and its destructor runs `dropRefIfMatches(dst, expected)` best-effort once the lane recovers; (b) a ledger-level settlement call a caller may invoke after an ambiguous append; (c) MergeTree-side reconciliation of an unexpected final-name ref against the part log. Needs a fault test with `LatchedChunkFaultBackend` (`Mode::LandedThenLost`) at the transaction level — today only `CASPartFolderAccess.MoveRetryAfterAmbiguousAppendIsIdempotent` covers the facade. Source: third umbrella review of `feature/cas-disk-transactions` (2026-10-23, major 2).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Fault test: a Move whose acknowledgement and verifying read are lost, followed by the MergeTree rollback path, leaves no committed ref under the final name once the lane recovers
- [ ] #2 The chosen compensation is documented next to `moveRefExact` and in `architecture/replication.md`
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
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Parts/PartFolderAccess.cpp:626 moveRefExact exists with no post-failure compensation visible; no transaction-level LandedThenLost Move test found in src/Disks/tests; task text records no later note. Changes: label needs:decision. Would settle it: a fault test (Mode::LandedThenLost on a Move at transaction level) showing the final-name ref survives the MergeTree rollback; none exists. Owner question: Which compensation: (a) the rename transaction's destructor runs dropRefIfMatches(dst, expected) once the lane recovers, (b) a ledger settlement call after an ambiguous append, or (c) MergeTree-side reconciliation against the part log?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the exact landed-write case and the mismatch with the current rollback path are visible in source.
Size: M (unchanged). Estimate: 3–5 d.
Assessment: size M, estimate 3–5 d (bucket 1w), complexity high, risk medium -> high, certainty high.
Recommendation: needs owner decision: Characterize the real rollback first and choose whether it must abort the final ref or can finish an exactly proven Move.
Finding: The landed Move is tested at the facade. CAS rollback drops only the old path, so it can leave the final ref behind.
Remaining work: For AC1, first add a transaction-level `MoveLandedThenLostDuringFinalRename` fixture using `LatchedChunkFaultBackend` and the disk transaction setup in `src/Disks/tests/gtest_cas_promote_republish.cpp:66–86`. Verify the selected Move record landed, the first call threw, cleanup really ran against the old path, and independent replay reports exact source and destination after transport recovery.
Links: CAS-346 supplies Move. CAS-395 owns the broader operation matrix, CAS-411 the pre-Keeper kill cut, and CAS-393 the INSERT dedup contract. A characterization test fits stabilization. Compensation spans the ledger and caller contract.
Owner questions: 1. Must a failed final rename abort its exact landed ref after recovery (current AC), or may the caller continue only after proving that same operation committed? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-417
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н7, gate G1: no silent wrong result or data loss).
What a user meets: An operation reported an error but its reference is durable: a part comes back after a restart (a duplicate on MergeTree, a detached part on Replicated).
Trigger and evidence: Mechanism found by reading the code; data loss or duplication was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: A Move whose acknowledgement and verifying read were both lost leaves the final-name ref behind a failed rename. Other tasks of the item: CAS-113, CAS-395, CAS-411.
Needs: An experiment: the failure matrix of CAS-395 on 26.8.
---
<!-- COMMENTS:END -->
