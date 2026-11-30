---
id: CAS-183
title: Report a retryable error while namespace removal is unresolved
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 21:06'
labels:
  - 'user-impact:medium'
  - 'area:ref-ledger'
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - R/Pool/CasRefLedger.cpp
priority: medium
type: bug
ordinal: 240000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A read can report a missing file while namespace removal is unresolved.

**Example.** A read racing a failed `DROP` can see the ref as absent.

**Goal.** Return a retryable error for an unresolved removal; preserve absence for an unknown namespace.

**Details.**
- Inside the removal-latch window `acquireReadableRefTableRuntime` returns `nullptr` (`R/Pool/CasRefLedger.cpp:621-623`, when `removal_admission_closed`), and `resolveRef` renders that as "no such ref" (`:293-299`).
- `appendRefOps` throws the retry-later class for the same state. A reader sees "absent" for "temporarily not admitting".
- Distinguish the latch from a namespace the catalog does not name, which should keep returning absent.
- Provenance: BACKLOG/ref-protocol.md#lane-residuals-2031-cas-017 residual 1. Verified 2026-09-26 against b1c34d03479 and 0dbbd797792 (latch check at :627 there).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A resolve during the latch window throws the retry-later class; a resolve of an unknown namespace still returns absent (gtest for both)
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
First recorded: 2026-08-21 (7a9b839cd49, by 'lane-residuals-2031-cas-017')

2031-triage CAS-017: residual 1 (read path answers absent instead of retry-later while `dropNamespace` holds the admission latch).

2026-11-12: the late-request bundle (branch `fix/antalya-26.8/cas-late-request-audit-bundle`) makes this window longer. A `DROP` whose `Live -> Removing` write was sent and not answered now leaves the lane closed until a retried `DROP` completes or the disk remounts, not only for the length of the drop. The final review of that branch notes that reads on that server see the table as absent for that whole time (`acquireReadableRefTableRuntime` returns no runtime while the lane is closed). A retry-later answer from `resolveRef` matters more with that change.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) keeps `removal_write_may_land` and adds `removing_observed` (c821aece830). A `beginRemoving` that lands after a remount leaves the row `Removing` under an open lane until a restart, a remount, a retried `DROP` or the GC leader's next round (accepted residual, d0e2d1a80bd). fc82bf0d80b latches a `Removing` row at the recovery confirmation.

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 widens the window this task describes. After a `DROP` whose `Live -> Removing` write was sent and failed, `removal_admission_closed` stays set until the `DROP` is retried or the disk is remounted, and `CasRefLedger::acquireReadableRefTableRuntime` still returns `nullptr` for it, so `resolveRef` reports the table's refs absent for that whole time. Before the PR the lane stayed closed this way only when the outcome of the removal write was unknown; now any sent removal write that failed keeps it closed.

2026-12-01, stabilization batch 1: not taken as a small fix. After a successful drop the lane stays closed, so 'closed means throw' would break the correct absent answer; the four PartFolderAccess callers need an audit and the owner's answer on proven-Removing semantics first. Evidence: tmp/stab/batch-01/DOSSIER.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasRefLedger.cpp:893-895 acquireReadableRefTableRuntime returns nullptr when removal_admission_closed; resolveRefOnRuntime (:359-373) turns a null runtime into nullopt (absent) with no distinction from an unnamed namespace. Changes: impact:availability. Pointers stale: CasRefLedger.cpp:621-623 and :293-299 moved to :893 and :372.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: stabilization PR: Return a read-specific retryable refusal for a point lookup while removal is unresolved, preserving established absence once removal is proven.
Finding: The warm latch hides unresolved writes as absence. A blanket throw would also break proven Removing semantics.
Remaining work: Give the shared point-resolution path a way to distinguish transient close from absence at the warm admission cut, without changing all consumers of the shared acquisition method. Prefer preserving absent for an exact durably proven `Removing` life, including both warm and cold paths, and returning `throwCasTransientUnavailable` for an unresolved send or active close before that proof.
Links: CAS-455 delivered sent-write tracking. CAS-367 owns the ambiguous-removal model and operational handling; CAS-454 owns the remaining across-remount late landing. Neither blocks this change, and it does not resolve the late write.
Owner questions: 1. Preserve confirmed `Removing` as absent for point reads, or require a retryable error until terminal evidence, including cold admissions? 2. Deliver to 26.8 first or include a narrow 26.6 backport?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-183
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: Retry the read.
Consequences: A point lookup during an unresolved `DROP` returns `FILE_DOESNT_EXIST` instead of a retryable error.
Exposure: Reads racing a `DROP`.
Fix: 5-8 h on 26.8, no 26.6 patch.
Effect on this task: The 26.6 backport option is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
