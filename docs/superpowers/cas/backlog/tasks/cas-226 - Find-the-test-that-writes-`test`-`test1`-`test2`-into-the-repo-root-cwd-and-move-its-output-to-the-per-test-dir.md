---
id: CAS-226
title: Find the test that leaves files in the repository root
status: Done
assignee: []
created_date: '2026-07-15'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - tests/clickhouse-test
priority: low
type: bug
ordinal: 284000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Find the test that leaves `test`, `test1` and `test2` in the repository root.

**Why.** The files can make local test runs fail.

**Goal.** Keep test output in its test directory and prevent known debris from poisoning a run.

**Details.**
- `clickhouse-local` overlays its default database on the current working directory. Stray `test`, `test1` and `test2` files can shadow `default.test` and fail ~19 `clickhouse-local` tests in a full run.
- The producer was not found. The shared worktree also collected fresh untracked files such as `03371_qbit_read_write_test_*.clickhouse` and `test_resize1`; these are not proven to have the same producer.
- Provenance: `BACKLOG/testing-and-ci.md` [GATE-DEBRIS]. The 2026-09-26 check against `8b87aa15d21` found no debris at that time.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The producing test is named and writes under its own test dir
- [ ] #2 The local praktika wrapper refuses or cleans known debris names at the repo root before a run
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
First recorded: 2026-07-15 (eddc07464bb, by 'GATE-DEBRIS')

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (3e1f48e9b6b5, c4ea50f9fa2c, dfcedd11af43). `gtest_filecache` writes to a temporary directory; a local stateless run stops when files shadow test tables. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: ls in /home/mfilimonov/workspace/ClickHouse/master root on 2026-11-21 shows 03371_qbit_read_write_test_*.clickhouse files and test_resize1 as fresh debris; producer still unnamed. Changes: impact:operability.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–7 h + CI.
Assessment: size S, estimate 4–7 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Move the identified file-cache inputs into owned temporary directories and add an early local stateless check that reports existing collisions.
Finding: FileCache gtests match all three July payloads byte for byte. QBit local suffixes leak through a separate cleanup error.
Remaining work: Place the three identified unit tests' source inputs in a unique RAII fixture-owned directory outside their cache roots, and preserve test file content, path-derived cache keys, and queue assertions. Audit the neighboring cwd inputs in the same fixture for the same leak. Have QBit use absolute paths under private test scratch for its three local outputs and keep the two server paths server-relative.
Links: No prerequisite. CAS-200 overlaps private unit artifact ownership at the gate level. CAS-210 may benefit from cleaner stateless evidence but its exclusions need their own review.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-226
---
<!-- COMMENTS:END -->
