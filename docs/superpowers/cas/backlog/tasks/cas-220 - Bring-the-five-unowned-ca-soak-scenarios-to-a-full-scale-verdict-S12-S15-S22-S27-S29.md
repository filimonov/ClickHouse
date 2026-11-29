---
id: CAS-220
title: "Complete five full-scale soak scenarios"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'complexity:medium'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:soak'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2w'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/RUN_HISTORY.md
  - utils/ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py
  - utils/ca-soak/scenarios/cards/s28_s33_corner.py
priority: medium
type: task
ordinal: 278000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Five soak scenarios still need full-scale results.

**Why.** S15 has only an inconclusive full-scale result, despite later smaller-scale passes.

**Goal.** Record a pass or fail for each scenario and complete its subtask.

**Details.**
- `utils/ca-soak/scenarios/RUN_HISTORY.md` has `full`-scale rows for 20 scenarios. Unresolved and not owned by another task: Historically S15 was inconclusive on a card bug (`:596`, `Code: 41 Cannot read DateTime: unexpected number of decimal`); S29 was inconclusive (`:347`, `:599`); S12, S22 and S27 passed at `ci` scale and have no `full`-scale row. Owned elsewhere: S03 (`CAS-152`), S05 (CAS-99), S23 (CAS-97), S01 (CAS-100), S07 (CAS-104), S10 (CAS-98), S11 (CAS-106).
- Provenance: BACKLOG/testing-and-ci.md [ci-full-scale-sweep]; verified 2026-09-26 against 8b87aa15d21. The 'RSS-attribution / manifest-cap measurement doc' sub-point is carried by CAS-100 and CAS-107.
- Update 2026-11-21: Remaining scope after the 2026-11-19 runs: only the five full-scale runs are missing (S15 DateTime card bug no longer reproduces: ci/dev passes at b34ad0c95972 and b92bd24789c9; S29 passed at ci scale 2026-11-19 04:50). The :596/:599 pointers are 2026-08-31 rows, not current blockers.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every subtask is done and each of the five scenarios has a `full`-scale row in `RUN_HISTORY.md` with pass or fail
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
First recorded: 2026-09-26 (5245fbc7a76, by 'ci-full-scale-sweep')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: rewrite (high). Evidence: utils/ca-soak/scenarios/RUN_HISTORY.md: still no passing full-scale row for any of S12, S15, S22, S27, S29 (last full rows S15 line 596 and S29 line 599 are inconclusive). But S15 passes at ci scale since 2026-08-31 (line 601, 717) and S29 passed at ci scale 2026-11-19 (line 715), so the stated blockers (S15 DateTime card bug, S29 inconclusive) are partly resolved.. Changes: impact:operability; description: Update paragraph appended. Links: Children CAS-220.1 to CAS-220.5 carry the five runs.. Pointers stale: RUN_HISTORY.md :596 and :599 cited as open blockers are superseded by later ci passes (lines 601, 715)..
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged.
Size: M (unchanged). Estimate: 4–6 days + stand.
Assessment: size M, estimate 4–6 days (bucket 2w), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Track five qualified full-profile verdicts, with an explicit prerequisite for S27 and updated evidence requirements for S15 and S29.
Finding: No conclusive full rows. S27 still needs CAS-217, and the S29 archive exposes an obsolete byte denominator.
Remaining work: Record engine SHA, harness revision and local diff, effective parameters, variant, and complete artifacts for each child. Use fresh runs, with the historical oracles plus targeted proof. For S12 retain all-node checksums/count and record actual shared-content dedup evidence. For S22 record mode/method deltas within the workload and expected rows, and correlate bounded attempts with request traces.
Links: CAS-220.1 through CAS-220.5 are the qualification units. CAS-217 precedes CAS-220.5 and overlaps CAS-29.1. CAS-308 covers prior proxy/body evidence. CAS-507 overlaps harness delivery and stand scheduling.
Owner questions: 1. Is the deliverable qualification of intent HEAD only, or are the two release-line binaries also required?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-220
---
<!-- COMMENTS:END -->
