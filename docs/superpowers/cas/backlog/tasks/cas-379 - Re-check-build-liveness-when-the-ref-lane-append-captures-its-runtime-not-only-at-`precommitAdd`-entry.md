---
id: CAS-379
title: Check build liveness when capturing the ref runtime
status: To Do
assignee: []
created_date: '2026-10-12 11:52'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:low'
  - 'area:ref-ledger'
  - 'area:write-path'
  - 'confidence:plausible'
  - 'risk:high'
  - 'needs:repro'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-ref.md
priority: high
type: bug
ordinal: 473000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A cancelled build may leave an owner in a newly created namespace life. A similar gap affects promotion after a remount.

**Example.** A drop cancels a build after `precommitAdd` checks `requireAlive`. The old append can then create a stray precommit in the successor life.

**Goal.** Check build liveness and its original namespace life and writer epoch when the append captures its runtime. Establish whether the race is reachable.

**Details.**
- The generic append can capture its runtime after cancellation or namespace rebirth. Promotion has a matching epoch-check gap.
- The code steps were verified; committed-data loss was inferred, not reproduced. The later recheck found only a leak.
- The codex model-atomicity audit found this on 2026-10-12: `docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-ref.md`, finding 2.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 verdict on reachability
- [ ] #2 liveness and life/epoch are checked under the same lock that captures the runtime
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
2026-10-13 recheck on 2a034cdb374 (docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/wave2-recheck-release-line.md): EXISTS in two forms, leak only (no loss found). Cancel form: `precommitAdd` passes `requireAlive`, drop completes (sets `cancelled`, drains row, erases slot), `namespaceLife` births L2, the closure never re-reads `cancelled` → orphan Live row + stray precommit (promote fails on sticky `cancelled`). Remount form: `promote` checks the epoch at entry, a self-remount finishes during its manifest GET; `maybeSweepStalePrecommits` clears its flag before the sweep finishes, so concurrent callers skip it. Fix: re-check cancelled/epoch/life inside the closure; clear the sweep flag on completion.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: PartWriteTxn::requireAlive still called at entry of each op (CasPartWriteTxn.cpp:312,379,553); no re-check inside the ref-lane append closure found. Changes: none. Would settle it: direct read of the precommitAdd append closure for a cancelled/life re-check; reachability verdict (AC1) not recorded.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 d.
Assessment: size S -> M, estimate 2–3 d (bucket 2-3d), complexity high, risk high, certainty high.
Recommendation: do now: Bind positive build mutations to their original mount and namespace life before the ledger can resolve a successor.
Finding: Name-based capture can birth a successor after cancellation. An old build can promote before the successor sweep removes its owner.
Remaining work: For AC2, capture an exact life and the original generation at the build's first authorized target admission, including legitimate first birth. Pass those expectations and a lifetime-safe cancellation check into a build-specific ledger entry. Prevent a cancelled or previously bound build from entering the absent-row creation path.
Links: CAS-378 overlaps on retirement but has its HEAD guard already. CAS-15 intersects cleanup outcome handling. No hard prerequisite or known unblock. Too much lifecycle surface for a small stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-379
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, broad exposure, understood and safe fix).
Workaround: None needed so far.
Consequences: An orphan catalog life or stray owner; committed-data loss is unproven.
Exposure: Needs a build to lose its namespace or writer incarnation mid-way (cancellation or remount).
Fix: Not written; 2-3 working days, risk high.
Effect on this task: No 26.6 port; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н3, gate G1: no silent wrong result or data loss).
What a user meets: A clean farewell at shutdown while a snapshot write is in flight; `FORGET` against a remount; a build after a cancel.
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Re-checks build liveness when the ref-lane append captures its runtime, not only at `precommitAdd` entry. Other tasks of the item: CAS-179, CAS-389, CAS-381.
Needs: An experiment: tests with a delayed store (from CAS-179) where the snapshot write arrives after the farewell.
---
<!-- COMMENTS:END -->
