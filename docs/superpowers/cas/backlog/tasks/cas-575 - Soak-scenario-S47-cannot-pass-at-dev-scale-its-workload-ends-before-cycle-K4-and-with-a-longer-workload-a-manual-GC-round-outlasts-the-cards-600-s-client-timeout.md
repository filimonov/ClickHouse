---
id: CAS-575
title: Keep S47 workload alive and allow enough time for GC
status: To Do
assignee: []
created_date: '2026-11-27 07:57'
updated_date: '2026-11-30 09:53'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:gc'
  - 'origin:soak'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s47_decommission_under_load.py
  - utils/ca-soak/scenarios/runs/20261127T055321_S47_seed20261127/report.md
  - tmp/soak-2970/LEDGER.md
priority: low
type: bug
ordinal: 680000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** S47 can end its workload too early or time out while waiting for GC.

**Why.** A 300-second run reached K4 after its workload ended; a longer run waited 752 seconds for GC.

**Goal.** Keep the workload alive through every cycle and allow GC to complete.

**Details.**
- S47 (pool-member decommission under load) has no passing run in `RUN_HISTORY.md`. Two runs on 2026-11-27 on the PR 2970 build show two limits of the card, not of the product:

- `--duration 300s`: the card starts its background workload for max(duration, 600 s); cycles A, K1, K2, K3 take about 28 min, so the workload has exited (rc=0) before K4 and the verdict "soak workload alive during every cycle" fails. 74 of 75 verdicts pass.
- `--duration 45m`: the workload stays alive, the pool accumulates, and the first `SYSTEM CAS GC RUN` of K3's rejoin takes 752 s on ch1: about 5 min waiting for the running background round, then a 458 s round (`pending_deletes` 304 s for 24149 bodies and 13043 intents, about 120 requests per second through the S3 proxy; `manifest_deletes` 88 s for 5590 manifests). `gc.gc_round` has a 600 s client timeout, so the card ends with `TimeoutError`. 62 of 62 verdicts recorded so far pass.

- Fix direction (harness): size the workload from the cycle list (or stop it by a signal when the cycles end), and give the rejoin's GC rounds a timeout that fits a round under load, or drive them without waiting for the reply. The round's delete rate is the subject of the GC request-cut work, not of this task.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S47 passes at dev scale with its default cycles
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
2026-11-30: three runs, three causes. Run 1 (600 s client timeout): TimeoutError as before. Run 2 (card now waits 3600 s for a manual GC round): 93/94, the 2700 s workload ended before cycle K5 because rounds take 330 to 393 s. Run 3 (5400 s workload): 73/75, the workload's final check failed with unreachable=86568 against reachable=43 (delete backlog: dangling 0, unaccounted 0; the drain was not watched to the end, so a leak is not excluded). OPEN in run 3: both replicas held 266596 rows with equal checksums while the failure dump's model_expected shows 260248 rows; not explained (candidates: inserts that returned an error but landed, see CAS-393; or the dump is older than the last inserts). Evidence: tmp/soak-2970/all-scenarios/REPORT.md (run of 2026-11-30 on the head of pull request 2974).
<!-- SECTION:NOTES:END -->
