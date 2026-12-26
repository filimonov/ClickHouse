---
id: CAS-118
title: Keep fsck exit-code help consistent with the code
status: Done
assignee: []
created_date: '2026-07-30'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'area:docs'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - programs/disks/CommandFsck.cpp
  - utils/ca-soak/soak/fsck.py
priority: low
type: chore
ordinal: 156000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The checker help can mislead operators about which findings cause a failure exit.

**Example.** The help lists specific findings, while `kFsckHardFindings` currently has eight entries.

**Goal.** Describe the exit rule without maintaining a separate list.

**Details.**
- The two dangling-only quotations below are historical. Current CLI help enumerates findings, and `kFsckHardFindings` now has eight entries. The cited harness path is absent in `cas-pr1`; check its current location.
- Historical task detail and provenance follow:

The rule executes in code (`FsckReport::clean` over `kFsckHardFindings`, `CA/Tools/CasFsck.h:205-211`; exit set in
`CommandFsck::executeImpl`, `programs/disks/CommandFsck.cpp:145-168`), but prose restates it where no build checks it, and
two restatements are already wrong: the operator-facing help `CommandFsck.cpp:26` ("Exits nonzero if any reachable object is
missing (dangling)") and `utils/ca-soak/soak/fsck.py:194` ("exits nonzero when dangling > 0"); the real set also has
`chain_broken` and `corrupted_runs`. Three such restatements were found wrong in one earlier round. Fix: point at the code.

Provenance: BACKLOG/operability-and-introspection.md#fsck-rule-restated-in-unfenceable-prose; verified 2026-09-26 against dd0ed2f263a. The code-fence half is DRAFT-7.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `CommandFsck`'s help text and `fsck.py` no longer enumerate the exit set; they name `kFsckHardFindings` and `CommandFsck::executeImpl` or say `any hard finding`
- [ ] #2 `git grep` for `exits nonzero` under `programs/disks` and `utils/ca-soak` finds no enumeration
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
First recorded: 2026-07-30 (f836fd80c40, by 'fsck-rule-restated-in-unfenceable-prose')

2026-12-01, stabilization: not taken as a small fix. The help text is correct today; the other half is in the soak harness (other tree). Evidence: tmp/stab/batch-01/DOSSIER-D.md.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (4e060b511461). The help text of `cas-fsck` names the code that decides the exit status. The edit of `fsck.py` is in the uncommitted `utils/ca-soak` changes. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 utils/ca-soak/soak/fsck.py:74 still enumerates dangling, chain_broken, corrupted_runs, lifeless_keys; CommandFsck.cpp description (:27-29) no longer has the wrong dangling-only sentence. Changes: none. Pointers stale: fsck.py:194 and CommandFsck.cpp:26 statements have moved or been reworded; remaining restatement is fsck.py:74. Would settle it: whether any other help text under programs/disks still restates the exit set.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1–2 h.
Assessment: size XS -> S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Replace the stale inventories with one short CLI contract and a code pointer in the harness.
Finding: Intent help lists seven exit classes. The master soak still lists four in two places and says dangling-only elsewhere.
Remaining work: In CLI help, describe exit 1 in batch mode for hard findings, with the `stale_edge` detail-note exception. In the harness wrapper and checkpoint comments, point to `kFsckHardFindings` for report classification and `CommandFsck::executeImpl` for exit behavior. Keep the independent stale-edge verdict and the explicit no-loss invariant. Clarify the mock test docstring while retaining its dangling example payload.
Links: DRAFT-7 owns stronger executable fences. CAS-9 owns incomplete-scan status, CAS-124 could add a finding, and CAS-59/CAS-60 cover batch status and utility docs. No prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-118
---
<!-- COMMENTS:END -->
