---
id: CAS-152
title: 'Re-run the full-scale S03 lease renewal soak'
status: To Do
assignee: []
created_date: '2026-09-01'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:mounts'
  - 'area:soak'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:defer'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/cards/s03_s05_scale.py
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequestBudget.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2244'
priority: medium
type: research
ordinal: 195000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Repeat the full-scale `S03` soak on current code and investigate any renewal anomalies.

**Why.** An earlier run lost a mount lease under storage saturation. A later fix may have addressed it, but full-scale acceptance remains open.

**Goal.** Record the run and identify a code path for any remaining early stop or attempt overrun.

**Details.**
- At `--scale full` on 2026-09-01T06:53, `RUN_HISTORY.md:710` recorded `Code: 210 ... mount lease not held`.
- `system.ca_event_log` showed two anomalies that the #2244 fix `7f932d31352` should prevent. On ch2, renewal stopped after 1 attempt with `remaining_confirmed_budget_ms = 1969` and `stop_cause = continue`. Check budget arithmetic, `now + margin < confirmed_deadline`, and loop exit.
- On ch1, one attempt took 23,755 ms against a 30 s TTL and a 5 s attempt timeout. RustFS had 256/256 permits in use and returned 503 after ~5 s.
- Engine migration `37c9bd4356b` and `9a6bcb68aca` budgeted an attempt by its whole envelope and fused a first attempt hung in connect. They may have addressed both anomalies.
- The original run did not reproduce at `dev`/`ci`. Issue #2431 later reproduced a related early fence at dev scale; see the note below.
- Later `mount_conflict` and `live_double_start` events followed the no-wall-clock-trust rule; they were not the fault.
- Provenance: `BACKLOG/mounts-and-lifecycle.md#renewal-gives-up-with-budget-left`. Verified 2026-09-26 against `b1c34d03479` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S03 at `--scale full` has run on current HEAD and its result is recorded in `RUN_HISTORY.md`
- [ ] #2 If a renewal still stops with confirmed budget left or an attempt exceeds its envelope, a bug task names the code path; otherwise this closes with the run as evidence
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
First recorded: 2026-09-01 (71b002a1047, by 'renewal-gives-up-with-budget-left')

Issue #2431 (open, 2026-09-24) reproduces a renewal giving up with budget left at dev scale on 26.6.4: fenced after 2-2.6 s with ~17 s of `remaining_confirmed_budget_ms`, `classification=external_lease_deadline`. The 'does not reproduce at dev/ci' line no longer holds; the fix is tracked by the u17 task `renewal-fences-with-budget-left`, which this task may close into.

2026-10-08: the full-scale S03 rerun is the acceptance run of 17b and is deferred with it (owner decision).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task note: full-scale S03 rerun deferred as acceptance run (2026-10-08); issue 2431 reproduces fence-with-budget-left at dev scale; AC1 run not recorded. Changes: none. Links: may close into the u17 task renewal-fences-with-budget-left. Would settle it: whether a full-scale S03 run on current HEAD exists in RUN_HISTORY.md (not found in utils/ca-soak of the checked trees).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 6.5–13.5 h + stand.
Assessment: size M, estimate 6.5–13.5 h (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: defer: Keep the owner’s deferral and retain S03 as the full-scale acceptance run for the shipped renewal behavior.
Finding: Current background renewal no longer uses the lease deadline. November S03 passes were dev/CI. Full-scale acceptance is open.
Remaining work: When scheduled, use an isolated two-node stand, pin the binary and harness SHAs plus disk/provider config, document actual prefill parts and blob counts, and keep default timing unless running a separately labeled comparison. Have S03 capture both replicas across prefill and idle GC, including mount identity, epoch, sequence, token-safe outcomes and lease pause/loss counters.
Links: CAS-298 shipped the ordinary renewal change and owns the distinct #2431 deterministic defect. CAS-343/CAS-486 cover physical attempt deadlines, CAS-150 covers fence/remount timeline, and CAS-344 covers S39.
Owner questions: 1. When lifting the deferral, is an intent-HEAD run sufficient, or should acceptance also repeat on the shipped 26.6 line?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-152
---
<!-- COMMENTS:END -->
