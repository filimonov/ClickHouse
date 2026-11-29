---
id: CAS-147
title: "Make `SYSTEM SHUTDOWN` graceful under the watchdog"
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:medium'
  - 'area:upstream'
  - 'area:mounts'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-5
dependencies: []
references:
  - src/Interpreters/InterpreterSystemQuery.cpp
  - src/Daemon/BaseDaemon.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f17
priority: high
type: upstream
ordinal: 189000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** `SYSTEM SHUTDOWN` can terminate a server before CAS finishes shutdown.

**Example.** A restart on `otel.demo` waited 36.5 s for a stale-looking mount lease.

**Goal.** Shut down cleanly and release the mount lease.

**Details.**
- The current fork still signals the process group at `src/Interpreters/InterpreterSystemQuery.cpp:422`; the watchdog forwards `SIGTERM` at `src/Daemon/BaseDaemon.cpp:715-727`.

- Historical report: `SYSTEM SHUTDOWN` sends `kill(0, SIGTERM)` to the whole process group (`src/Interpreters/InterpreterSystemQuery.cpp:419`). In a container that group holds the watchdog, which forwards every signal except `SIGINT` to the server (`src/Daemon/BaseDaemon.cpp:673-679`).
  So the server gets `SIGTERM` twice within a millisecond, and a second delivery means immediate termination. clickhouse-operator 0.27.2 restarts a host on every config change with `SYSTEM SHUTDOWN`, so every such restart on otel.demo was unclean. All four restarts in the week were unclean: no ref-lane drain (`_ckpt` write cancelled), a 36.5 s wait on the stale-looking mount lease, a recovery seal, and GC round 1383 lost after 2 h 38 min (audit F17, F28).
  This affects any ClickHouse under the watchdog, not only CAS.
  Fix: signal only the server's own pid, or have the watchdog not forward a signal whose `si_pid` is the child. Check upstream master first.

- Historical report: Provenance: BACKLOG/gc.md#otel-demo-s3-budget-audit-2026-09-25 (F17, one of the nine findings not threaded elsewhere).
  Verified 2026-09-26 against d4be7f7045a and 0dbbd797792: `kill(0, SIGTERM)` and the forwarding branch unchanged.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `SYSTEM SHUTDOWN` on a server started under the watchdog logs one termination signal and a clean shutdown
- [ ] #2 After that shutdown a CAS disk's next mount does not report a predecessor whose death was not proven clean
- [ ] #3 The change is a separate upstream pull request with its own test
- [ ] #4 The CAS operations docs note that a pod delete is graceful where `SYSTEM SHUTDOWN` was not, until the fix is in the deployed version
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
First recorded: 2026-09-26 (83949645ce7, by 'audit F17')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 adds CAS behaviour that needs a graceful shutdown: the catalog's drop worker stops an `Atomic` table's namespace removal when `IsServerShuttingDown` is set (`ContentAddressedTransaction::removeRecursive`, `tableRemovalResumesAfterRestart`), and the removal finishes after the restart. A double `SIGTERM` ends the process without that. The integration test `test_cas_request_window::test_shutdown_hands_atomic_drop_to_restart` sends one `SIGTERM` to the server PID for this reason.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: src/Interpreters/InterpreterSystemQuery.cpp:422 still calls kill(0, SIGTERM); upstream master has the same (InterpreterSystemQuery.cpp:475); no upstream PR found. Changes: none. Pointers stale: cited :419 is now :422; BaseDaemon.cpp:673-679 not re-checked. Upstream: not-found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 6–10 h + CI.
Assessment: size S -> M, estimate 6–10 h (bucket 2-3d), complexity low, risk low -> medium, certainty high.
Recommendation: do now: Send SQL shutdown only to the server PID in a standalone upstream change and test it with watchdog forwarding enabled.
Finding: SQL still signals the group. The watchdog can relay a second SIGTERM, forcing exit before the CAS farewell.
Remaining work: Change only the `Type::SHUTDOWN` signal target in `InterpreterSystemQuery::execute` to `::kill(::getpid(), SIGTERM)`, retaining access checks and errno propagation. This scopes the query to its server and leaves watchdog forwarding, operator-requested second signals and `SYSTEM KILL` intact. A child-sender filter would still leave group delivery to unrelated peers.
Links: No named prerequisites. CAS-405.3 tracks mount recovery timing and CAS-134 tracks visibility of long GC rounds. A candidate for one commit in stabilization after the separate upstream fix exists.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-147
---
<!-- COMMENTS:END -->
