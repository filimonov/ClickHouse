---
id: CAS-180
title: Protect rollback from allocation failures
status: Done
assignee: []
created_date: '2026-08-24'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:read-path'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - R/Parts/PartFolderAccess.cpp
priority: medium
type: bug
ordinal: 237000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An allocation failure during rollback may terminate the server.

**Example.** A failed publish can enter rollback while memory is exhausted.

**Goal.** Verify the live rollback path and protect it from throwing across a `noexcept` boundary.

**Details.**
- The original claim about both helpers is historical. Production rollback now uses `dropRefIfMatches`; the bare `dropRefBestEffort` call is test-only.

- `CachedPartFolderAccess::dropRefBestEffort` (`R/Parts/PartFolderAccess.cpp:598-616`) and `dropRefIfMatches` (`:618-677`) are `noexcept` and call `eraseView` after their `try`.
`eraseView` (`:277-284`) builds `key.cacheKey()` and calls `recordDecision`, both allocating. A memory-limit exception there terminates the process.
These run on the rollback path under memory pressure, where allocation is most likely to fail.

- Provenance: BACKLOG/ref-protocol.md#noexcept-ref-drop-allocates (opus review NV-5). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792. Same class: CAS-113, noexcept-destructor-allocation-nits.

- Update 2026-11-21: Remaining scope is `dropRefBestEffort` only (`PartFolderAccess.cpp:782-801`): `dropRefIfMatches` already runs `eraseView` under `SCOPE_EXIT_MEMORY_SAFE` via `dropRefExact`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Inject an allocation failure in `eraseView` in a gtest; verify neither helper terminates and live rollback diagnostics stay safe.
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
First recorded: 2026-08-24 (45efac389eb, by 'noexcept-ref-drop-allocates')

2026-10-22: CAS-408 folds `dropRefIfMatches` onto `dropRefExact`, which runs `eraseView` from `SCOPE_EXIT_MEMORY_SAFE`; `dropRefBestEffort` is untouched by it. Verified on `feature/cas-disk-transactions` @ 7a16106160c (`PartFolderAccess.cpp:836-840`).

2026-12-01, stabilization batch 3: not taken as a small fix. dropRefBestEffort has only test callers, the live path is already guarded, and criterion 1 has no injection seam: the task needs a rewrite. Evidence: tmp/stab/batch-03/SPEC.md.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (1ea46b087076, 47da52496173). `dropRefBestEffort` is gone. A memory limit after the publication does not lose the outcome and does not stop the rollback: `CASCommitRollback.AMemoryLimitAfterThePublicationStillRollsBackTheRef` fails when any one of the three changes is reverted. It is skipped in sanitizer builds. The criterion names `eraseView`; its wording needs the owner. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Parts/PartFolderAccess.cpp:782-801 dropRefBestEffort is noexcept and still calls eraseView (:800) after its try; dropRefIfMatches (:803) now delegates to dropRefExact which runs eraseView in SCOPE_EXIT_MEMORY_SAFE (:832). Changes: description: Update paragraph appended. Pointers stale: line numbers moved; dropRefIfMatches no longer has the problem.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the remaining bare invalidation on 26.8 is in a test-only helper; the live rollback has a separate diagnostic allocation risk and 26.6 still has the original bug.
Size: XS -> S (label updated). Estimate: 3–5 h + optional backport.
Assessment: size XS -> S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Retire the unused unconditional helper and focus the production regression on the precise rollback contract and any supported 26.6 backport.
Finding: Bare erase is test-only on 26.8. Live rollback diagnostics can still allocate, and 26.6 retains both bare erases.
Remaining work: Remove the unused unconditional method and its two test calls, moving the outage/counter coverage to `dropRefIfMatches` with an exact binding. Exercise a retained view, confirmed removal and append refusal, checking invalidation on both exits, preservation of the original transaction exception, and accurate failure accounting.
Links: CAS-408 already delivered the conditional consolidation on 26.8. CAS-113 shares `eraseView` but owns durable publish outcome recording. No blocking prerequisite or downstream dependency found.
Owner questions: 1. Include a focused 26.6 conditional rollback backport, or close the rewritten task after 26.8 cleanup?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-180
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure).
Workaround: None needed.
Consequences: An allocation failure inside a `noexcept` rollback helper terminates the server.
Exposure: An out-of-memory throw exactly during rollback of a failed publish.
Fix: Small guard, 2-4 h for 26.6, not written.
Effect on this task: The 26.6 backport is dropped; the 26.8 cleanup continues.
---
<!-- COMMENTS:END -->
