---
id: CAS-9
title: Show which fsck checks ran
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:low'
  - 'area:fsck'
  - 'area:observability'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G4'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
  - programs/disks/CommandFsck.cpp
  - src/Interpreters/InterpreterSystemQuery.cpp
priority: low
type: bug
ordinal: 15000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An fsck result can omit checks without making its coverage clear.

**Example.** A `--namespace` scan skips pool-wide classification but its summary can resemble a full scan.

**Goal.** Show scan scope and per-family coverage to operators and automation.

**Details.**
- The old partial-verdict claim below is now false: `FsckReport::clean` rejects partial reports (`Tools/CasFsck.h:336-339`). Other coverage markers remain the task.
- Historical context (corrected above where needed): Historically, verdict honesty was the concern, not scan misclassification. `FsckReport::clean` (`CA/Tools/CasFsck.h:252-258`) formerly checked only
`kFsckHardFindings` and not `partial` (field `:166`), and `cas-fsck --partial` formerly exited 0 after a deadline-truncated scan
(`programs/disks/CommandFsck.cpp`, no `partial` check before the exit throws). That was a false consistency proof for automation. Both now reject a partial result (`CasFsck.h:336-339`, `CommandFsck.cpp:284-288`).
Three more families run conditionally with no marker: GC-snapshot runs and `corrupted_runs` are read only when an
unreferenced blob exists (`CA/Tools/CasFsck.cpp:816`); `stale_edge` only under `detail` (`:906`), and SQL always passes
`detail=false` (`src/Interpreters/InterpreterSystemQuery.cpp:2623`); a `--namespace` scan skips pool-wide classification
(`CasFsck.cpp:721`, `:1054`) yet prints a summary line shaped exactly like a full run's. Corrupt runs still stop GC loudly
(`CasBlobInDegree.cpp`, `SourceEdgeRunReader::verifyAgainst`), which is why this is low priority.

Provenance: BACKLOG/operability-and-introspection.md#fsck-clean-verdict-has-no-coverage-flag (2031-triage CAS-100, CAS-049; absorbs [fsck-partial-degrade-false-consistency]); related #lifecycle-verbs-wait-out-uncancellable-scans (u08-oper-b); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `clean` returns false and `cas-fsck` exits nonzero when the scan is partial; preserve this behavior
- [x] #2 `FsckReport` carries a per-family checked marker, rendered on the summary line and the SQL row next to the counters it qualifies
- [ ] #3 A scoped run's summary line says it is scoped
- [ ] #4 Tests cover a partial scan, a pool without unreferenced blobs, and a scoped scan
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
First recorded: 2026-08-04 (f08734d17df, by 'fsck-partial-degrade-false-consistency')

2026-12-18: PR 3123 (https://github.com/Altinity/ClickHouse/pull/3123, "Give SYSTEM CAS FSCK a typed verdict, a stop and metrics") merged into `antalya-26.8` as merge commit `5f80481dbc1b`. `SYSTEM CAS FSCK` returns one typed row (`status`, `first_failure_reason`, `is_partial`, `checks_failed` and the per-class counts), can be stopped, and publishes `CASFsck*` metrics. Not checked against this task: whether the row names each check that ran (its acceptance criteria one by one).

Owner decision 2026-12-23: `NULL` in a counter that was not measured is the per-family marker of criterion 2. A finding from an incomplete scan keeps its number, and `is_partial` is set. Left: the scoped flag on the summary line and its test.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Tools/CasFsck.h:176-179,215-217 say unchecked/partial do not make a report unclean; CommandFsck.cpp keeps --partial. Changes: none. Pointers stale: CasFsck.h:252-258 clean() moved; fsck gained an unchecked counter (namespaces not checked) since filing, which covers part of the per-family marker idea.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 13–19 h.
Assessment: size M, estimate 13–19 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Make deadline-truncated runs fail with their diagnostic counts intact and expose coverage for each conditional check.
Finding: Partial still exits zero without findings. HEAD now audits runs without unreferenced blobs. Scope and stale-edge coverage are absent.
Remaining work: Add the partial condition to `clean` and throw a typed timeout after printing CLI diagnostics, preserving individual hard-finding counts. Record scan scope before the first I/O. Track coverage where checks settle, distinguishing disabled/out of scope, ran with no work, completed and incomplete.
Links: No prerequisite. CAS-9's verdict contract is needed by CAS-55 and CAS-140. CAS-502 shares snapshot instrumentation and CAS-10 shares report field plumbing.
Owner questions: 1. For a completed scan with `unchecked>0`, should the CLI preserve success with explicit coverage flags or return a separate incomplete status? Recommend preserving status for this task and making consumers opt into full coverage.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-9
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б4, gate G4: pool is operable and verifiable).
What a user meets: `cas-fsck` on a real pool takes hours or does not reach a verdict, and a partial run exits with code 0.
Trigger and evidence: Observed (GCS 2026-11-19, 43,227 bodies): the summary took 2 min 23 s before GC, hung for 8+ min after GC and was killed at 12 min 43 s; `--detail` takes 0.29 s per manifest, about 3.5 h for 43k, killed at 27 min; `--verify-intents` took 14 min 43 s for 4,393 intents. In July: a 29 GiB pool, code 159 with no result after 731 s (CAS-140). Progress reporting by phase is already fixed; the speed is not.
Workaround today: Run `--namespace` and `--partial` in pieces; there is no overall verdict.
This task's part: Makes `cas-fsck` report which checks did not run and not call a partial scan clean (today an interrupted run exits 0 with no findings); 2-3 d. Other tasks of the item: CAS-502, CAS-140, CAS-124.
Needs: Just the work.
---

author: Claude
created: 2026-11-24 20:18
---
Partly delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit ca228d7e1a4 'Fail a cut-short cas-fsck scan and name the phase that was running'). AC 1 for the CLI: a `--partial` scan cut by its deadline exits non-zero with `TIMEOUT_EXCEEDED` and still prints `partial=1`; stateless test `05488`. Remains: AC 2 (per-family checked markers), AC 3 (a scoped run says it is scoped), AC 4, and `FsckReport::clean` for the SQL path.
---
<!-- COMMENTS:END -->
