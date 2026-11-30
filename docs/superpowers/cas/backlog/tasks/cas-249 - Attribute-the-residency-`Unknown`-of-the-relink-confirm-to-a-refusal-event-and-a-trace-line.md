---
id: CAS-249
title: Explain when a relink confirmation cannot find a resident table
status: To Do
assignee: []
created_date: '2026-06-07'
updated_date: '2026-11-30 21:06'
labels:
  - 'user-impact:medium'
  - 'area:replication'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:issue'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - src/Disks/tests/gtest_cas_confirm_exact_ref.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2364'
  - 'https://github.com/Altinity/ClickHouse/issues/2310'
priority: medium
type: enhancement
ordinal: 314000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot see why a relink confirmation could not check a table. The confirmation may return `Unknown` without a counter or trace.

**Example.** A busy pool evicts a table from its cache. A relink returns `Unknown`, but no refusal event explains it.

**Goal.** Make both missing-table states visible to operators. Keep the confirmation conservative.

**Details.**
- Current code: `CasRefLedger.cpp:571-576` returns silently for both states. The old line pointers below refer to an earlier revision.
- 
Rule 2 (residency) of `CasRefLedger::confirmExactRef` (`CA/Pool/CasRefLedger.cpp:447-460`) returns `ConfirmAnswer::Unknown` for a
namespace absent from `ref_name_slots` or with no current runtime, before the `refuse` lambda (`:470`) that gives every other
refusal a `CASRelinkConfirmRefused*` event and a TRACE line. Cache-budget eviction, catalog-life removal and remount all erase
the slot the same way. Under `alter`-suite load (hundreds of short-lived tables on one pool) eviction is likely, so a field
`Unknown` here cannot be told from an unrecovered mount. After rule 3 was fixed (issue #2310), this is the next cause of
`Unknown` and the only invisible one. PR #2364 built exactly this (`CASRelinkConfirmRefusedTableNotResident` + two gtests, gated
green) and was closed unmerged 2026-09-16; neither branch has it. Fit the name into CAS-170.3's event merge.

Provenance: BACKLOG/issue-2310.md#open-items [attach-partition-cas-relink-residency]; absorbs the residency part of u12's merge from gcs.md#relink-confirm-lane-livelock ('no refusal counter observed live'); the live-observation criterion stays in CAS-170.1. Related CAS-170.3, CAS-123. Post-fix GCS baseline: 230/230 `yes`, zero `unproven`, vs 2999 `unproven` in two hours pre-fix. Verified 2026-09-26 against 6eb16e1cc56 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A residency refusal increments a `CASRelinkConfirmRefused*` event and logs the reason at TRACE, like every other rule
- [ ] #2 gtests in `gtest_cas_confirm_exact_ref.cpp` cover the absent-slot and no-runtime arms
- [ ] #3 A rerun of `alter_attach_partition_cas` part 1 reports per node the `Relink confirm is unproven` count and every `CASRelinkConfirmRefused%` value (`system_events_show_zero_values = 1`)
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
First recorded: 2026-06-07 (07a483c65e0, by 'open-items')

Issue #2310 was closed on 2026-09-25 (rule-3 fix released in 26.6.4); this residency `Unknown` is its remaining open cause and is not covered by the closure.

2026-12-01, stabilization batch 1: not taken as a small fix. The silent answer is deliberate per a code comment, so the task reverses a decision; needs the owner's choice of counter or trace-only (trace-only would be two LOG_TRACE lines), and the event name belongs to CAS-170.3. Evidence: tmp/stab/batch-01/DOSSIER.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no `CASRelinkConfirmRefusedTableNotResident` anywhere under src on the checked branch; only SlotMoved and SlotUnreadable refusal events seen in Pool/CasPool.cpp:50-51. Changes: label quick-win. Links: fit into CAS-170.3 event merge; related CAS-123. Pointers stale: CasRefLedger.cpp:447-460 / :470 line numbers not re-checked. Would settle it: direct read of confirmExactRef rule 2 for a non-event Unknown answer.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + gate.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: needs owner decision: Decide whether to expose residency misses as a separate diagnostic series before finalizing the relink event names.
Finding: Both residency returns are intentionally silent. Cold admission makes the empty-current arm reachable on HEAD.
Remaining work: If approved, put both residency arms through `refuseConfirm` with one dedicated event and Trace reasons for absent slot and absent current runtime. Describe them as observed local states and give the named reader a cache/residency diagnostic alongside ordinary mount and lane health. Preserve `Unknown`, the locked memory-only lookup, the slot-read gate, and the wire contract.
Links: CAS-170.3 owns final event grouping and depends on CAS-170.1 for the live gate. Make one naming decision with CAS-2. CAS-123 covers receiver outcomes separately.
Owner questions: 1. Should the sender export a distinct residency counter plus Trace (recommended for comparison under churn), or keep the health series limited to lane and mount states and add Trace only?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-249
---
<!-- COMMENTS:END -->
