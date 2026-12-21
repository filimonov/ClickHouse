---
id: CAS-544
title: Allow a retried DROP to clear writer cleanup duties
status: To Do
assignee: []
created_date: '2026-11-27 00:32'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'area:write-path'
  - 'origin:review'
  - 'confidence:solid'
  - 'complexity:medium'
  - 'risk:high'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
  - tmp/intents/gaps/SPEC-STOP.md
priority: medium
type: bug
ordinal: 649000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failed `DROP` can leave cleanup work that blocks every retry.

**Example.** After 100 catalog conflicts, an insert can leave a duty even when its precommit never reached the queue.

**Goal.** Let the terminal removal clear duties for the admitted namespace life.

**Details.**
- `Pool::dropNamespace` drains writer-cleanup duties first (`drainWriterCleanupDuties`) with an ordinary ref-log append. After a failed `DROP` the removal lane stays closed, and the closed lane refuses that append, so every retried `DROP` fails before the terminal append that would discharge the duty. Two ways a duty reaches a closed lane:
- `PartWriteTxn::precommitAdd` sets `PrecommitState::Uncertain` before `appendRefOps`; only the typed `RefAdmissionRefusedException` clears it. An exception before that refusal keeps `Uncertain` and `~PartWriteTxn` queues a duty, although the precommit never reached the ref queue. Example on a healthy store: 100 catalog conflicts end a `DROP` and leave the row `Live` with the lane closed; an insert then hits its query memory limit while `CasRefLedger::namespaceLife` reads and decodes the whole catalog.
- A precommit that was durable before the lane closed always leaves a duty.

- Consequence: the table cannot be dropped and the mount's build floor stays pinned (the orphan sweep refuses later builds) until a restart; the `a removal write may still land` row of `docs/en/antalya/cas/operations/troubleshooting.md` tells the operator to restart the server if the retried `DROP` fails.

- Exists before PR 2970 in a wider form: every refused insert left a duty. PR 2970 fixed the typed refusal; the two cases above remain.

- Fix direction: record per item, without throwing, whether the precommit may have been sent, at the ref-log dispatch boundary, and keep a duty only then. On a closed lane skip the ordinary drain; the terminal append discharges the duties of the exact admitted life; retire a build sequence only after the terminal record or an exact absence proves its binding gone.

- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (must fix 1) and `AB-FINAL-REVIEW-r6-sol.md` (must fix 2); the second case is section `#sep-duty` of `tmp/intents/gaps/SPEC-STOP.md`. Related: CAS-52 (duties of namespaces nobody writes again).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An insert whose precommit throws before it reaches the ref queue (query memory limit in `namespaceLife`) leaves no cleanup duty, and the retried `DROP` completes (gtest, red before the fix)
- [ ] #2 A precommit durable before the lane closed does not block the retried `DROP`: the terminal removal discharges its duty, for both `Pool::dropNamespace` overloads (gtest)
- [ ] #3 A precommit that may have been sent keeps its duty, and a successor life's duty is untouched
- [ ] #4 The restart step for this case is removed from the `a removal write may still land` row of `docs/en/antalya/cas/operations/troubleshooting.md`
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `Pool::drainWriterCleanupDuties` (`Pool/CasPool.cpp:1985`) still drains first through an ordinary `appendRefOps`; `precommitAdd` sets `Uncertain` before the append (`Pool/CasPartWriteTxn.cpp:913`). `troubleshooting.md:47` still tells the operator to restart. Left: Fix, three gtests, docs row. Priority high -> medium: the main defect is fixed or has a workaround.
<!-- SECTION:NOTES:END -->
