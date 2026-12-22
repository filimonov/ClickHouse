---
id: CAS-417
title: Resolve an ambiguous part rename before rollback
status: To Do
assignee: []
created_date: '2026-10-22 23:27'
updated_date: '2026-12-22 14:45'
labels:
  - 'user-impact:medium'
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
**Problem.** A failed part rename may have succeeded in the ref ledger. After restart, its rows may appear despite an insert error.

**Example.** The store loses both the `Move` reply and the verifying read.

**Goal.** Test the rollback and settle the exact outcome without leaving an unintended final reference.

**Details.**
- `moveRefExact` appends a Move through `appendRefOps`. The ledger reads before reissuing. If it can read a landed write, it reports success.
- If both the PUT acknowledgement and the verifying read are lost, the lane wedges. The call throws write-retry-later (`NETWORK_ERROR`) even if the record is durable.
- `MergeTree` treats the rename as failed. The in-memory part retains `tmp_*`; rollback tries to rename it to `delete_tmp_*`. The source is gone, so `moveDirectory` returns silently. After restart, the final-name ref can load as a real part; a replicated table detaches it as unexpected. Thus rows of an INSERT that reported an error may appear.
- A completion check in `moveRefExact`, like the `republishRef` `NETWORK_ERROR` branch, cannot settle this. `resolveRef` reads the wedged lane in memory and sees the pre-Move state. The next append settles the wedge through `resolveWedgeOnce`.
- Options: (a) the one-shot disk transaction records `{dst, expected}` and its destructor calls `dropRefIfMatches(dst, expected)` best-effort once the lane recovers; (b) expose a ledger settlement call after an ambiguous append; (c) reconcile an unexpected final-name ref against the part log in `MergeTree`.
- Add a transaction-level fault test with `LatchedChunkFaultBackend` and `Mode::LandedThenLost`. `CASPartFolderAccess.MoveRetryAfterAmbiguousAppendIsIdempotent` currently covers the facade.
- Source: third umbrella review of `feature/cas-disk-transactions` (2026-10-23, major 2). The user-visible outcome remains unproven.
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

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).

2026-12-22: option (a) of this task is the first fix proposed in CAS-656. The expectation here that the rows 'may appear' is wrong once a merge ran before the table reload: see CAS-656.
<!-- SECTION:NOTES:END -->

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
