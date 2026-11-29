---
id: CAS-61
title: "Decide whether to upstream strict disk command exit codes"
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:upstream'
  - 'area:tooling'
  - 'complexity:small'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:review'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:1d'
milestone: m-5
dependencies:
  - CAS-232
  - CAS-59
references:
  - programs/disks/DisksApp.cpp
  - tests/integration/test_replicated_database/test.py
documentation:
  - docs/superpowers/cas/BACKLOG/docs-and-cleanup.md
priority: low
type: upstream
ordinal: 75000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The CAS branch and upstream differ in command failure exit status.

**Why.** Some non-interactive commands can report success after a failure.

**Goal.** Decide the shared CLI contract and upstream it if approved.

**Details.**

- `DisksApp::main` returns 1 for a failing command that opts into `exits_nonzero_on_error` in non-interactive `--query` runs (`programs/disks/DisksApp.cpp:622-623`; guarded by `query.has_value()`, so the REPL still exits 0).
  It rides in the CAS branch because CAS gating needs it, but it changes a shared tool for every user.
  Facts the upstream PR must carry: within one `--query` batch the code is reset once and each opted-in failure sets it to 1, so a later success does not clear an earlier failure; `remove` throws on an absent path while `list` does not, though ordinary commands do not currently opt into nonzero error status.
  It exposed a latent defect: `tests/integration/test_replicated_database/test.py::test_replicated_table_structure_alter` read `metadata_path` after `DETACH DATABASE`, got an empty string, and its `remove` silently failed, so the scenario was never exercised; the fix reads the path first and asserts it is non-empty.
  The 2026-08-03 sweep of every `--query` use in `tests/`, `ci/`, `utils/` found only that victim.
- Provenance: BACKLOG/operability-and-introspection.md#disks-exit-code-upstream; facts from docs/superpowers/cas/upstream.md G-item (deleted by 85c95839160); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
  Coordinator: parent under the #refactor-group-g task if it exists; drop that dependency otherwise.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An upstream pull request contains only the exit-code change, the stable mapping, the test fix and a changelog line
- [ ] #2 The CAS branch no longer carries the change once the upstream PR is merged and synced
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
Belongs to the Group G upstream carve-out parent CAS-232 (dependency link set; the parent was created after this task).

First recorded: 2026-08-04 (0a17684b9d2, by 'disks-exit-code-upstream')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: upstream programs/disks/DisksApp.cpp has no `--query` exit-code propagation (no last_command_exit_code); the local branch has it from the cherry-pick of Altinity PR 2159 (c770be91e83). The multiple-of-256 truncation guard is already upstream (PR 82348), so the 'stable mapping' part of the carve shrinks. Changes: none. Pointers stale: DisksApp.cpp:622-623 cited; query exit path is now at :652-653. Would settle it: whether the stable-mapping scope (CAS-59 remainder) is still wanted in the carved PR. Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 1 day + review/sync.
Assessment: size S, estimate 1 day (bucket 1d), complexity low, risk low -> medium, certainty high.
Recommendation: needs owner decision: Decide whether to upstream strict batch status for ordinary commands before preparing a compatibility-sensitive CLI change.
Finding: 26.8 intentionally gates only CAS, while local upstream still returns 0 for caught batch errors. The carve needs a contract decision.
Remaining work: If approved, change only the generic CLI dispatch and return path on upstream master. Prefer 0 for a successful batch and 1 for any caught batch failure, including unknown names and argument parsing, while retaining per-command diagnostics, continuation, and the normal REPL status. Leave the startup mapping to its own contract. Port the metadata-path fix and verify exact absence before restart using the disk fixture.
Links: CAS-232 is the carve-out parent and is tracked in parallel. CAS-59 owns the 26.6 raw-return bug and informs the mapping choice. CAS-60 can document today's 26.8 behavior before this proposal. This belongs in a standalone upstream PR.
Owner questions: 1. Upstream strict status for all caught batch failures, or retain the CAS-only contract and retire the generic carve-out? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-61
---
<!-- COMMENTS:END -->
